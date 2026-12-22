//! Shared selector compilation, caching and boolean evaluation.
mod compiler;
mod environment;
mod pair;

pub use crate::labels::LabelMap;
use crate::labels::LabelSet;
use cel::common::ast::{IdedExpr, SourceInfo};
use cel::common::value::CowVal;
use cel::context::VariableResolver;
use cel::{ExecutionError, Value};
pub use compiler::SelectorError;
use compiler::{LabelScope, guard_value, prepare};
use environment::evaluate;
use lru::LruCache;
pub use pair::PairSelector;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use thiserror::Error;

struct AlertLabels<'a>(&'a LabelMap);

impl VariableResolver for AlertLabels<'_> {
    fn resolve<'b>(&'b self, variable: &str) -> Option<CowVal<'b, 'b>> {
        (variable == "labels").then_some(CowVal::Borrowed(&self.0.value))
    }
}

#[derive(Debug, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct EvalError {
    pub message: String,
}

/// A CEL selector over the labels of one alert.
#[derive(Clone, Debug)]
pub struct Selector {
    source: String,
    expression: Arc<IdedExpr>,
    depth: usize,
}

pub(crate) struct SelectorCache(Mutex<LruCache<String, Arc<Selector>>>);
impl Default for SelectorCache {
    fn default() -> Self {
        Self(Mutex::new(LruCache::new(NonZeroUsize::new(256).unwrap())))
    }
}

impl SelectorCache {
    pub(crate) fn get(&self, source: &str) -> Option<Arc<Selector>> {
        self.0.lock().unwrap().get(source).cloned()
    }

    pub(crate) fn compile(&self, source: &str) -> Result<Arc<Selector>, SelectorError> {
        if let Some(hit) = self.get(source) {
            return Ok(hit);
        }
        let compiled = Arc::new(Selector::compile(source)?);
        self.0
            .lock()
            .unwrap()
            .put(source.to_owned(), compiled.clone());
        Ok(compiled)
    }
}

impl Selector {
    pub fn compile(source: &str) -> Result<Self, SelectorError> {
        let (mut expression, info, depth) = prepare(source, LabelScope::Single)?;
        guard_value(&mut expression);

        let empty = LabelSet::empty();
        validate_result(&expression, &AlertLabels(&empty.label_map()), depth, &info)?;

        Ok(Self {
            source: info.source,
            expression: Arc::new(expression),
            depth,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn matches(&self, labels: &LabelSet) -> Result<bool, EvalError> {
        self.matches_map(&labels.label_map())
    }

    pub(crate) fn matches_map(&self, labels: &LabelMap) -> Result<bool, EvalError> {
        evaluate_bool(&self.expression, &AlertLabels(labels), self.depth)
    }
}

fn validate_result(
    expression: &IdedExpr,
    resolver: &dyn VariableResolver,
    depth: usize,
    info: &SourceInfo,
) -> Result<(), SelectorError> {
    let message = match evaluate(expression, resolver, depth) {
        Ok(Value::Bool(_)) => return Ok(()),
        Ok(_) => "selector must return a boolean".into(),
        Err(
            error @ (ExecutionError::NoSuchOverload(_)
            | ExecutionError::UndeclaredReference(_)
            | ExecutionError::UnexpectedType { .. }
            | ExecutionError::Interrupted),
        ) => evaluation_message(error),
        Err(_) => return Ok(()),
    };
    Err(SelectorError::at(message, expression.id, info))
}

fn evaluate_bool(
    expression: &IdedExpr,
    resolver: &dyn VariableResolver,
    depth: usize,
) -> Result<bool, EvalError> {
    let message = match evaluate(expression, resolver, depth) {
        Ok(Value::Bool(result)) => return Ok(result),
        Ok(_) => "selector must return a boolean".into(),
        Err(error) => evaluation_message(error),
    };
    Err(EvalError { message })
}

fn evaluation_message(error: ExecutionError) -> String {
    match error {
        // The value budget is the only source of interruption for this context.
        ExecutionError::Interrupted => "selector exceeds the intermediate value size budget".into(),
        error => error.to_string(),
    }
}

#[cfg(test)]
mod tests;
