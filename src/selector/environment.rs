//! Thread-local CEL environment, overloads, and execution budgets.
use cel::common::ast::IdedExpr;
use cel::common::types::{
    CelBool, CelList, CelMap, CelString, DYN_TYPE, LIST_TYPE, MAP_TYPE, STRING_TYPE,
};
use cel::common::value::{CowVal, Val};
use cel::context::VariableResolver;
use cel::{Context, Env, ExecutionError, RuntimeOptions, Value};
use lru::LruCache;
use regex::{Regex, RegexBuilder};
use std::cell::Cell;
use std::num::NonZeroUsize;
use std::sync::{Arc, LazyLock, Mutex};
const EVAL_STACK_BYTES: usize = 32 * 1024 * 1024;
// Reserve space for nested interpreter frames, including larger debug frames.
const EVAL_STACK_PER_LEVEL: usize = 128 * 1024;
pub(super) const LABEL_LOOKUP: &str = "@label";
pub(super) const SOURCE_LABELS: &str = "@source";
pub(super) const TARGET_LABELS: &str = "@target";
pub(super) const ORDERED_RANGE: &str = "@ordered_range";
pub(super) const CHARGE_VALUE: &str = "@charge_value";
// Charge estimated allocation work across the evaluation, before CEL copies values.
const VALUE_BUDGET_BYTES: usize = 8 * 1024 * 1024;
// Allow for boxed values and their slots in a collection, including spare capacity.
const VALUE_OVERHEAD_BYTES: usize = 64;

thread_local! {
    static VALUE_BUDGET: Cell<usize> = const { Cell::new(0) };
    // Each CEL context takes an Arc. Keep its reference counter local to
    // the evaluating worker instead of contending on it for every selector.
    pub(super) static ENV: Arc<Env> = environment();
}

fn environment() -> Arc<Env> {
    let mut env = Env::stdlib().with_optional_support(false);
    env.set_options(RuntimeOptions::default().with_max_iterations(10_000));
    env.add_overload(
        ORDERED_RANGE,
        "ordered_range",
        vec![DYN_TYPE],
        ordered_range,
    )
    .expect("unique ordered range overload");
    env.add_overload(
        CHARGE_VALUE,
        "charge_value_dyn",
        vec![DYN_TYPE],
        charge_value,
    )
    .expect("unique value budget overload");
    env.add_overload(
        LABEL_LOOKUP,
        "label_map_string",
        vec![MAP_TYPE, STRING_TYPE],
        label_lookup,
    )
    .expect("unique label lookup overload");
    // Indexing a computed value can select either a label or a list item.
    env.add_overload(
        LABEL_LOOKUP,
        "list_index",
        vec![LIST_TYPE, DYN_TYPE],
        label_lookup,
    )
    .expect("unique list lookup overload");
    env.add_member_overload(
        "matches",
        "cached_string_matches",
        STRING_TYPE,
        vec![STRING_TYPE],
        regex_matches,
    )
    .expect("unique member matches overload");
    env.add_overload(
        "matches",
        "cached_matches",
        vec![STRING_TYPE, STRING_TYPE],
        regex_matches,
    )
    .expect("unique global matches overload");
    Arc::new(env)
}

static REGEX_CACHE: LazyLock<Mutex<LruCache<String, Arc<Regex>>>> =
    LazyLock::new(|| Mutex::new(LruCache::new(NonZeroUsize::new(1024).unwrap())));

pub(super) fn cached_regex(pattern: &str) -> Result<Arc<Regex>, regex::Error> {
    let mut cache = REGEX_CACHE.lock().expect("regex cache lock poisoned");
    if let Some(regex) = cache.get(pattern) {
        return Ok(Arc::clone(regex));
    }
    drop(cache);
    let regex = Arc::new(RegexBuilder::new(pattern).size_limit(1024 * 1024).build()?);
    REGEX_CACHE
        .lock()
        .unwrap()
        .put(pattern.to_owned(), Arc::clone(&regex));
    Ok(regex)
}

fn regex_matches<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let text = args[0]
        .downcast_ref::<CelString>()
        .expect("string receiver");
    let pattern = args[1].downcast_ref::<CelString>().expect("string pattern");
    let regex = cached_regex(pattern.inner())
        .map_err(|error| ExecutionError::function_error("matches", error))?;
    Ok(CowVal::owned(CelBool::from(regex.is_match(text.inner()))))
}

fn label_lookup<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let mut args = args.into_iter();
    let collection = args.next().unwrap();
    let key = args.next().unwrap();
    let result = match collection {
        CowVal::Borrowed(value) => value.as_indexer().expect("map or list").get(key.as_ref()),
        CowVal::Owned(value) => value
            .into_indexer()
            .expect("map or list")
            .steal(key.as_ref())
            .map(CowVal::Owned),
    };
    match result {
        Err(ExecutionError::NoSuchKey(_)) => Ok(CowVal::Borrowed(&*EMPTY_LABEL)),
        result => result,
    }
}

fn charge_value<'b, 'v>(mut args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let value = args.remove(0);
    VALUE_BUDGET.with(|budget| {
        // CEL treats interruption as fatal, including inside boolean operators and macros.
        let remaining =
            subtract_value_size(budget.get(), value.as_ref()).ok_or(ExecutionError::Interrupted)?;
        budget.set(remaining);
        Ok(value)
    })
}

// Map iteration must be stable across alert updates and process restarts.
// Normalize at the point of iteration so expressions returning maps work too.
fn ordered_range<'b, 'v>(args: Vec<CowVal<'b, 'v>>) -> Result<CowVal<'b, 'v>, ExecutionError> {
    let value = charge_value(args)?;
    let Some(map) = value.downcast_ref::<CelMap>() else {
        return Ok(value);
    };
    let mut keys: Vec<_> = map.inner().keys().collect();
    keys.sort_unstable();
    let keys: Vec<Box<dyn Val>> = keys
        .into_iter()
        .map(|key| {
            let name = key
                .inner()
                .downcast_ref::<CelString>()
                .expect("label maps have string keys");
            Box::new(CelString::from(name.inner().to_owned())) as Box<dyn Val>
        })
        .collect();
    Ok(CowVal::owned(CelList::from(keys)))
}

fn subtract_value_size(remaining: usize, value: &dyn Val) -> Option<usize> {
    let remaining = remaining.checked_sub(VALUE_OVERHEAD_BYTES)?;
    if let Some(text) = value.downcast_ref::<CelString>() {
        remaining.checked_sub(text.inner().len())
    } else if let Some(list) = value.downcast_ref::<CelList>() {
        list.inner().iter().try_fold(remaining, |remaining, item| {
            subtract_value_size(remaining, item.as_ref())
        })
    } else if let Some(map) = value.downcast_ref::<CelMap>() {
        map.inner()
            .iter()
            .try_fold(remaining, |remaining, (key, value)| {
                subtract_value_size(subtract_value_size(remaining, key.inner())?, value.as_ref())
            })
    } else {
        Some(remaining)
    }
}

static EMPTY_LABEL: LazyLock<CelString<'static>> = LazyLock::new(|| CelString::from(""));

pub(super) fn evaluate(
    expression: &IdedExpr,
    resolver: &dyn VariableResolver,
    depth: usize,
) -> cel::ResolveResult {
    VALUE_BUDGET.set(VALUE_BUDGET_BYTES);
    // The rewrite may insert a guard at each AST level and around the root.
    let stack_needed = (2 * depth + 3) * EVAL_STACK_PER_LEVEL;
    stacker::maybe_grow(stack_needed, EVAL_STACK_BYTES, || {
        let mut context = Context::with_env(ENV.with(Arc::clone));
        context.set_variable_resolver(resolver);
        Value::resolve(expression, &context)
    })
}
