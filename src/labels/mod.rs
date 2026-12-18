use std::{collections::BTreeMap, fmt, sync::OnceLock};
mod cel_map;
pub use cel_map::LabelMap;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum LabelError {
    #[error("label names cannot be empty")]
    EmptyName,
    #[error("at least one label must have a nonempty value")]
    EmptySet,
}

#[derive(Debug, Serialize)]
#[serde(transparent)]
pub struct LabelSet {
    labels: BTreeMap<String, String>,
    #[serde(skip)]
    fingerprint: Fingerprint,
    #[serde(skip)]
    label_map: OnceLock<LabelMap>,
}

impl PartialEq for LabelSet {
    fn eq(&self, other: &Self) -> bool {
        self.labels == other.labels
    }
}

impl Eq for LabelSet {}

impl LabelSet {
    pub fn new(mut labels: BTreeMap<String, String>) -> Result<Self, LabelError> {
        labels.retain(|_, value| !value.is_empty());
        if labels.contains_key("") {
            return Err(LabelError::EmptyName);
        }
        if labels.is_empty() {
            return Err(LabelError::EmptySet);
        }

        let mut fingerprint = FNV_OFFSET;
        for (name, value) in &labels {
            for byte in name
                .bytes()
                .chain([0xff])
                .chain(value.bytes())
                .chain([0xff])
            {
                fingerprint = (fingerprint ^ u64::from(byte)).wrapping_mul(FNV_PRIME);
            }
        }
        Ok(Self {
            label_map: OnceLock::new(),
            labels,
            fingerprint: Fingerprint(fingerprint),
        })
    }

    pub fn empty() -> Self {
        let labels = BTreeMap::new();
        Self {
            label_map: OnceLock::new(),
            labels,
            fingerprint: Fingerprint(FNV_OFFSET),
        }
    }

    pub fn get(&self, name: &str) -> &str {
        self.labels.get(name).map_or("", String::as_str)
    }

    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    pub(crate) fn as_map(&self) -> &BTreeMap<String, String> {
        &self.labels
    }

    pub(crate) fn label_map(&self) -> &LabelMap {
        self.label_map.get_or_init(|| LabelMap::new(&self.labels))
    }
}

const FNV_OFFSET: u64 = 14_695_981_039_346_656_037;
const FNV_PRIME: u64 = 1_099_511_628_211;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Fingerprint(pub u64);

impl fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}
