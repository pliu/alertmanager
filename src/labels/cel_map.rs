use cel::common::types::{CelMap, CelString};
use cel::common::value::Val;
use std::collections::{BTreeMap, HashMap};

/// The labels of one alert, prepared for CEL.
#[derive(Debug)]
pub struct LabelMap {
    pub(crate) value: CelMap<'static>,
}

impl LabelMap {
    pub fn new(labels: &BTreeMap<String, String>) -> Self {
        let entries = labels
            .iter()
            .map(|(name, value)| {
                (
                    name.clone().into(),
                    Box::new(CelString::from(value.clone())) as Box<dyn Val>,
                )
            })
            .collect::<HashMap<_, _>>();
        Self {
            value: entries.into(),
        }
    }
}
