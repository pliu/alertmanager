use cel::common::ast::{CallExpr, Expr, IdedExpr, LiteralValue, operators};
use cel::common::value::CowVal;
use cel::context::VariableResolver;

use super::{
    EvalError, LabelMap, SelectorError,
    compiler::{LabelScope, guard_value, prepare},
    environment::{LABEL_LOOKUP, SOURCE_LABELS, TARGET_LABELS},
    evaluate_bool, validate_result,
};
use crate::labels::LabelSet;

/// A CEL selector over the labels of a source alert and a target alert.
#[derive(Clone, Debug)]
pub struct PairSelector {
    source: String,
    expression: IdedExpr,
    depth: usize,
    joins: Vec<(String, String)>,
    source_filter: Option<IdedExpr>,
    target_filter: Option<IdedExpr>,
}

impl PairSelector {
    pub fn compile(source: &str) -> Result<Self, SelectorError> {
        let (mut expression, info, depth) = prepare(source, LabelScope::Pair)?;
        let mut joins = Vec::new();
        // A top-level disjunction has no required conjuncts to index.
        let mut parts = if binary_args(&expression, operators::LOGICAL_OR).is_some() {
            PartialExpressions::default()
        } else {
            split(&expression, &mut joins)
        };
        for part in [&mut parts.source, &mut parts.target].into_iter().flatten() {
            guard_value(part);
        }
        guard_value(&mut expression);

        let empty = LabelSet::empty();
        validate_result(&expression, &PairLabels::new(&empty, &empty), depth, &info)?;

        Ok(Self {
            source: info.source,
            expression,
            depth,
            joins,
            source_filter: parts.source,
            target_filter: parts.target,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    /// Label pairs (source label, target label) that must be equal.
    pub fn join_labels(&self) -> &[(String, String)] {
        &self.joins
    }

    pub fn source_matches(&self, source: &LabelSet) -> Result<bool, EvalError> {
        if self.source_filter.is_none() {
            return Ok(true);
        }
        self.part_matches(
            self.source_filter.as_ref(),
            &PairLabels {
                source: Some(source.label_map()),
                target: None,
            },
        )
    }

    pub fn target_matches(&self, target: &LabelSet) -> Result<bool, EvalError> {
        if self.target_filter.is_none() {
            return Ok(true);
        }
        self.part_matches(
            self.target_filter.as_ref(),
            &PairLabels {
                source: None,
                target: Some(target.label_map()),
            },
        )
    }

    /// Evaluate the full expression with CEL's conjunction and error semantics.
    pub fn matches(&self, source: &LabelSet, target: &LabelSet) -> Result<bool, EvalError> {
        evaluate_bool(
            &self.expression,
            &PairLabels::new(source, target),
            self.depth,
        )
    }

    fn part_matches(
        &self,
        part: Option<&IdedExpr>,
        labels: &PairLabels,
    ) -> Result<bool, EvalError> {
        part.map_or(Ok(true), |expression| {
            evaluate_bool(expression, labels, self.depth)
        })
    }
}

struct PairLabels {
    source: Option<LabelMap>,
    target: Option<LabelMap>,
}

impl PairLabels {
    fn new(source: &LabelSet, target: &LabelSet) -> Self {
        Self {
            source: Some(source.label_map()),
            target: Some(target.label_map()),
        }
    }
}

impl VariableResolver for PairLabels {
    fn resolve<'b>(&'b self, variable: &str) -> Option<CowVal<'b, 'b>> {
        let labels = match variable {
            SOURCE_LABELS => self.source.as_ref(),
            TARGET_LABELS => self.target.as_ref(),
            _ => None,
        }?;
        Some(CowVal::Borrowed(&labels.value))
    }
}

#[derive(Clone, Debug, Default)]
struct PartialExpressions {
    source: Option<IdedExpr>,
    target: Option<IdedExpr>,
}

fn split(node: &IdedExpr, joins: &mut Vec<(String, String)>) -> PartialExpressions {
    if let Some([left, right]) = binary_args(node, operators::LOGICAL_AND) {
        let left = split(left, joins);
        let right = split(right, joins);
        return PartialExpressions {
            source: conjunction(node.id, left.source, right.source),
            target: conjunction(node.id, left.target, right.target),
        };
    }

    let mut parts = PartialExpressions::default();
    if let Some((source, target)) = join_labels(node) {
        joins.push((source.to_owned(), target.to_owned()));
    } else {
        let part = match (
            references(node, SOURCE_LABELS),
            references(node, TARGET_LABELS),
        ) {
            (true, false) => &mut parts.source,
            (false, true) => &mut parts.target,
            _ => return parts,
        };
        *part = Some(node.clone());
    }
    parts
}

fn conjunction(id: u64, left: Option<IdedExpr>, right: Option<IdedExpr>) -> Option<IdedExpr> {
    match (left, right) {
        (Some(left), Some(right)) => Some(IdedExpr {
            id,
            expr: Expr::Call(CallExpr {
                func_name: operators::LOGICAL_AND.into(),
                target: None,
                args: vec![left, right],
            }),
        }),
        (part, None) | (None, part) => part,
    }
}

fn binary_args<'a>(node: &'a IdedExpr, function: &str) -> Option<&'a [IdedExpr; 2]> {
    match &node.expr {
        Expr::Call(call) if call.func_name == function && call.target.is_none() => {
            call.args.as_slice().try_into().ok()
        }
        _ => None,
    }
}

fn join_labels(node: &IdedExpr) -> Option<(&str, &str)> {
    fn literal_label(node: &IdedExpr) -> Option<(&str, &str)> {
        let [map, key] = binary_args(node, LABEL_LOOKUP)?;
        match (&map.expr, &key.expr) {
            (Expr::Ident(name), Expr::Literal(LiteralValue::String(key))) => {
                Some((name, key.inner()))
            }
            _ => None,
        }
    }

    let [left, right] = binary_args(node, operators::EQUALS)?;
    match (literal_label(left)?, literal_label(right)?) {
        ((SOURCE_LABELS, source), (TARGET_LABELS, target))
        | ((TARGET_LABELS, target), (SOURCE_LABELS, source)) => Some((source, target)),
        _ => None,
    }
}

fn references(node: &IdedExpr, variable: &str) -> bool {
    match &node.expr {
        Expr::Ident(name) => name == variable,
        Expr::Call(call) => call
            .target
            .iter()
            .map(Box::as_ref)
            .chain(&call.args)
            .any(|child| references(child, variable)),
        Expr::Select(select) => references(&select.operand, variable),
        Expr::List(list) => list
            .elements
            .iter()
            .any(|child| references(child, variable)),
        Expr::Comprehension(comp) => [
            &comp.iter_range,
            &comp.accu_init,
            &comp.loop_cond,
            &comp.loop_step,
            &comp.result,
        ]
        .into_iter()
        .any(|child| references(child, variable)),
        _ => false,
    }
}
