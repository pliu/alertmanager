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
        Self::from_pairs(labels.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    }

    pub(super) fn from_pairs<'a>(pairs: impl Iterator<Item = (&'a str, &'a str)>) -> Self {
        let entries = pairs
            .map(|(name, value)| {
                (
                    name.to_owned().into(),
                    Box::new(CelString::from(value.to_owned())) as Box<dyn Val>,
                )
            })
            .collect::<HashMap<_, _>>();
        Self {
            value: entries.into(),
        }
    }
}
