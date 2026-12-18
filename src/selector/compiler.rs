//! Parse, validate and rewrite single-alert and pair selectors.
use super::environment::{
    CHARGE_VALUE, ENV, LABEL_LOOKUP, ORDERED_RANGE, SOURCE_LABELS, TARGET_LABELS, cached_regex,
};
use cel::common::ast::{CallExpr, Expr, IdedExpr, LiteralValue, SourceInfo, operators};
use cel::{ParseError, ParseErrors};
use std::fmt;
use std::sync::{Arc, LazyLock, Mutex};
use std::thread;
use thiserror::Error;

const MAX_SOURCE_BYTES: usize = 4096;
// CEL's recursive syntax recovery can use more stack than its nesting limit suggests.
const PARSER_STACK_BYTES: usize = 64 * 1024 * 1024;
const MAX_AST_DEPTH: usize = 96;
const NESTING_ERROR: &str = "selector is nested too deeply";
#[derive(Debug, PartialEq, Eq, Error)]
pub struct SelectorError {
    pub message: String,
    pub line: Option<u32>,
    pub column: Option<u32>,
}

impl fmt::Display for SelectorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let (Some(line), Some(column)) = (self.line, self.column) {
            write!(f, "line {line}, column {column}: ")?;
        }
        f.write_str(&self.message)
    }
}

impl SelectorError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            line: None,
            column: None,
        }
    }

    pub(super) fn at(message: impl Into<String>, id: u64, info: &SourceInfo) -> Self {
        let mut error = Self::new(message);
        if let Some((start, _)) = info.offset_for(id)
            && let Some(prefix) = info.source.get(..start as usize)
        {
            error.line = Some(prefix.bytes().filter(|&byte| byte == b'\n').count() as u32 + 1);
            error.column =
                Some(prefix.rsplit('\n').next().unwrap_or("").chars().count() as u32 + 1);
        }
        error
    }

    fn from_parse(error: ParseError) -> Self {
        let (line, column) = error.pos;
        let mut result = Self {
            message: error.msg,
            line: u32::try_from(line).ok().filter(|&line| line > 0),
            column: u32::try_from(column).ok().filter(|&column| column > 0),
        };
        // CEL's macro expander reports byte columns from the source offsets.
        // Lexer/parser diagnostics and other visitor errors use character columns.
        if error.expr_id == 0
            && !result.message.starts_with("Syntax error: ")
            && let (Some(line), Some(column), Some(info)) =
                (result.line, result.column, error.source_info)
            && let Some(prefix) = info
                .source
                .split('\n')
                .nth((line - 1) as usize)
                .and_then(|text| text.get(..(column - 1) as usize))
        {
            result.column = Some(prefix.chars().count() as u32 + 1);
        }
        result
    }

    fn from_parse_errors(errors: ParseErrors) -> Self {
        let mut errors = errors.errors;
        // CEL can emit a follow-up macro error before the actual nesting diagnostic.
        // Its parse listener also wraps some nesting diagnostics in debug output.
        if let Some(index) = errors.iter().position(|error| {
            error.msg.starts_with("Recursion limit of ")
                || (error
                    .msg
                    .starts_with("Syntax error: OtherError(ParseError {")
                    && error.msg.contains("msg: \"Recursion limit of "))
        }) {
            let mut error = Self::from_parse(errors.swap_remove(index));
            error.message = NESTING_ERROR.into();
            return error;
        }
        errors
            .into_iter()
            .next()
            .map_or_else(|| Self::new("could not parse selector"), Self::from_parse)
    }
}

#[derive(Clone, Copy)]
pub(super) enum LabelScope {
    Single,
    Pair,
}

pub(super) fn prepare(
    source: &str,
    scope: LabelScope,
) -> Result<(IdedExpr, SourceInfo, usize), SelectorError> {
    if source.len() > MAX_SOURCE_BYTES {
        return Err(SelectorError::new("selector exceeds 4096 bytes"));
    }
    if source.trim().is_empty() {
        return Err(SelectorError::new("selector is empty"));
    }

    let (mut expression, info) = parse(source)?;
    let mut depth = 0;
    check(&expression, scope, &mut Vec::new(), &info, 0, &mut depth)?;
    rewrite(&mut expression, scope);
    Ok((expression, info, depth))
}

fn parse(source: &str) -> Result<(IdedExpr, SourceInfo), SelectorError> {
    use std::sync::mpsc::{SyncSender, sync_channel};
    type Parsed = Result<(IdedExpr, SourceInfo), SelectorError>;
    type Job = (String, SyncSender<Parsed>);
    // Reuse a bounded number of large parser stacks, even during a burst
    // of unrelated requests. The caller handles all validation after parsing.
    static WORKERS: LazyLock<Result<SyncSender<Job>, String>> = LazyLock::new(|| {
        let (jobs, queue) = sync_channel::<Job>(16);
        let queue = Arc::new(Mutex::new(queue));
        for _ in 0..2 {
            let queue = queue.clone();
            thread::Builder::new()
                .name("cel-parser".into())
                .stack_size(PARSER_STACK_BYTES)
                .spawn(move || {
                    loop {
                        let job = queue.lock().unwrap().recv();
                        let Ok((source, reply)) = job else { break };
                        let parsed = std::panic::catch_unwind(|| {
                            ENV.with(|env| env.parser().parse_with_source_info(&source))
                        })
                        .map_err(|_| SelectorError::new("selector parser failed"))
                        .and_then(|r| r.map_err(SelectorError::from_parse_errors));
                        let _ = reply.send(parsed);
                    }
                })
                .map_err(|error| error.to_string())?;
        }
        Ok(jobs)
    });
    let pool = WORKERS
        .as_ref()
        .map_err(|e| SelectorError::new(format!("cannot start selector parser: {e}")))?;
    let (reply, result) = sync_channel(1);
    pool.send((source.to_owned(), reply))
        .map_err(|_| SelectorError::new("selector parser stopped"))?;
    result
        .recv()
        .map_err(|_| SelectorError::new("selector parser stopped"))?
}

// Match the source spellings of the allowed maps and return their runtime variable names.
fn label_variable(expression: &Expr, scope: LabelScope) -> Option<&'static str> {
    match (scope, expression) {
        (LabelScope::Single, Expr::Ident(name)) if name == "labels" => Some("labels"),
        (LabelScope::Pair, Expr::Select(select)) if !select.test && select.field == "labels" => {
            match &select.operand.expr {
                Expr::Ident(name) if name == "source" => Some(SOURCE_LABELS),
                Expr::Ident(name) if name == "target" => Some(TARGET_LABELS),
                _ => None,
            }
        }
        _ => None,
    }
}

fn check<'a>(
    node: &'a IdedExpr,
    scope: LabelScope,
    bound: &mut Vec<&'a str>,
    info: &SourceInfo,
    depth: usize,
    max_depth: &mut usize,
) -> Result<(), SelectorError> {
    let error = |message: &str| SelectorError::at(message, node.id, info);
    // Macro expansion can produce a deeper tree than the source parser sees.
    if depth > MAX_AST_DEPTH {
        return Err(error(NESTING_ERROR));
    }
    *max_depth = (*max_depth).max(depth);
    if label_variable(&node.expr, scope).is_some() {
        return Ok(());
    }
    let depth = depth + 1;
    match &node.expr {
        Expr::Ident(name) => {
            if !bound.contains(&name.as_str()) {
                let hint = match scope {
                    LabelScope::Single => format!("Use `labels.{name}` to read a label."),
                    LabelScope::Pair if matches!(name.as_str(), "source" | "target") => {
                        format!("Use `{name}.labels` to access this alert's labels.")
                    }
                    LabelScope::Pair if name == "labels" => {
                        "Use `source.labels` or `target.labels` to access labels.".into()
                    }
                    LabelScope::Pair => {
                        format!(
                            "Use `source.labels.{name}` or `target.labels.{name}` to read a label."
                        )
                    }
                };
                return Err(error(&format!("unknown variable `{name}`. {hint}")));
            }
        }
        Expr::Call(call) => {
            check_call(call, node.id, info)?;
            for child in call.target.iter().map(Box::as_ref).chain(&call.args) {
                check(child, scope, bound, info, depth, max_depth)?;
            }
        }
        Expr::Select(select) => {
            if matches!(scope, LabelScope::Pair)
                && select.test
                && select.field == "labels"
                && let Expr::Ident(name) = &select.operand.expr
                && matches!(name.as_str(), "source" | "target")
            {
                return Err(error(&format!(
                    "has requires a label field, such as has({name}.labels.team)"
                )));
            }
            check(&select.operand, scope, bound, info, depth, max_depth)?;
        }
        Expr::List(list) => {
            for child in &list.elements {
                check(child, scope, bound, info, depth, max_depth)?;
            }
        }
        Expr::Comprehension(comp) => {
            if let Some(name) = std::iter::once(comp.iter_var.as_str())
                .chain(comp.iter_var2.as_deref())
                .find(|&name| {
                    matches!(name.trim_start_matches('.'), "labels" | "source" | "target")
                })
            {
                return Err(error(&format!("macro variable `{name}` is reserved")));
            }
            check(&comp.iter_range, scope, bound, info, depth, max_depth)?;
            check(&comp.accu_init, scope, bound, info, depth, max_depth)?;

            let outer_scope = bound.len();
            bound.push(&comp.accu_var);
            bound.push(&comp.iter_var);
            bound.extend(comp.iter_var2.as_deref());
            check(&comp.loop_cond, scope, bound, info, depth, max_depth)?;
            check(&comp.loop_step, scope, bound, info, depth, max_depth)?;
            bound.truncate(outer_scope + 1);
            check(&comp.result, scope, bound, info, depth, max_depth)?;
            bound.truncate(outer_scope);
        }
        Expr::Map(_) | Expr::Struct(_) => {
            return Err(error("map and struct literals are unavailable"));
        }
        Expr::Literal(LiteralValue::Bytes(_)) => {
            return Err(error("byte literals are unavailable"));
        }
        Expr::Unspecified => return Err(error("expected an expression")),
        Expr::Literal(_) => {}
    }
    Ok(())
}

fn check_call(call: &CallExpr, id: u64, info: &SourceInfo) -> Result<(), SelectorError> {
    use operators::*;
    match call.func_name.as_str() {
        CONDITIONAL | LOGICAL_AND | LOGICAL_OR | LOGICAL_NOT | SUBSTRACT | ADD | MULTIPLY
        | DIVIDE | MODULO | EQUALS | NOT_EQUALS | GREATER_EQUALS | LESS_EQUALS | GREATER | LESS
        | NEGATE | INDEX | NOT_STRICTLY_FALSE | IN | "contains" | "startsWith" | "endsWith"
        | "size" | "int" | "uint" | "double" | "string" | "bool" => Ok(()),
        "matches" => {
            let pattern = match (call.target.as_ref(), call.args.as_slice()) {
                (Some(_), [pattern]) | (None, [_, pattern]) => pattern,
                _ => {
                    return Err(SelectorError::at(
                        "matches expects a string and a pattern",
                        id,
                        info,
                    ));
                }
            };
            let Expr::Literal(LiteralValue::String(pattern_text)) = &pattern.expr else {
                return Err(SelectorError::at(
                    "matches requires a string literal pattern",
                    pattern.id,
                    info,
                ));
            };
            cached_regex(pattern_text.inner()).map_err(|error| {
                SelectorError::at(
                    format!("invalid regular expression: {error}"),
                    pattern.id,
                    info,
                )
            })?;
            Ok(())
        }
        name => Err(SelectorError::at(
            format!("unknown function `{name}`"),
            id,
            info,
        )),
    }
}

fn rewrite(node: &mut IdedExpr, scope: LabelScope) {
    if let Some(name) = label_variable(&node.expr, scope) {
        node.expr = Expr::Ident(name.into());
        return;
    }
    match &mut node.expr {
        Expr::Select(select) => {
            rewrite(&mut select.operand, scope);
            if !select.test {
                node.expr = Expr::Call(CallExpr {
                    func_name: LABEL_LOOKUP.into(),
                    target: None,
                    args: vec![
                        std::mem::take(&mut select.operand),
                        IdedExpr {
                            id: node.id,
                            expr: Expr::Literal(LiteralValue::String(
                                std::mem::take(&mut select.field).into(),
                            )),
                        },
                    ],
                });
            }
        }
        Expr::Call(call) => {
            // Preserve CEL's in-place map/filter append pattern. Its list elements
            // are charged individually before CEL clones and appends them.
            let macro_append = matches!(&call.args[..],
                [accumulator, list]
                    if matches!(&accumulator.expr, Expr::Ident(name) if name.starts_with('@'))
                    && matches!(list.expr, Expr::List(_)));
            let charge_operands = call.func_name == operators::ADD && !macro_append;
            if call.func_name == operators::INDEX {
                call.func_name = LABEL_LOOKUP.into();
            }
            if let Some(target) = &mut call.target {
                rewrite(target, scope);
            }
            for child in &mut call.args {
                rewrite(child, scope);
                if charge_operands {
                    guard_value(child);
                }
            }
        }
        Expr::List(list) => {
            for child in &mut list.elements {
                rewrite(child, scope);
                guard_value(child);
            }
        }
        Expr::Comprehension(comp) => {
            for child in [
                &mut comp.iter_range,
                &mut comp.accu_init,
                &mut comp.loop_cond,
                &mut comp.loop_step,
                &mut comp.result,
            ] {
                rewrite(child, scope);
            }
            // CEL clones entries as it binds them and may reserve collection
            // space based on the range before checking the iteration budget.
            wrap_value(&mut comp.iter_range, ORDERED_RANGE);
        }
        _ => {}
    }
}

pub(super) fn guard_value(node: &mut IdedExpr) {
    wrap_value(node, CHARGE_VALUE);
}

fn wrap_value(node: &mut IdedExpr, function: &str) {
    let id = node.id;
    let value = std::mem::take(node);
    *node = IdedExpr {
        id,
        expr: Expr::Call(CallExpr {
            func_name: function.into(),
            target: None,
            args: vec![value],
        }),
    };
}
