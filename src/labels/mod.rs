use std::{collections::BTreeMap, fmt};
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

/// Sorted names and values in a single UTF-8 buffer. Each entry stores
/// the end of its name and the end of its value, both on character boundaries.
#[derive(Debug, PartialEq, Eq)]
pub struct LabelSet {
    text: Box<str>,
    ends: Box<[(usize, usize)]>,
    fingerprint: Fingerprint,
}

impl Serialize for LabelSet {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl LabelSet {
    pub fn new(mut labels: BTreeMap<String, String>) -> Result<Self, LabelError> {
        labels.retain(|_, value| !value.is_empty());
        if labels.contains_key("") {
            return Err(LabelError::EmptyName);
        }
        if labels.is_empty() {
            return Err(LabelError::EmptySet);
        }

        let mut text = String::with_capacity(labels.iter().map(|(k, v)| k.len() + v.len()).sum());
        let mut ends = Vec::with_capacity(labels.len());
        let mut fingerprint = FNV_OFFSET;
        for (name, value) in &labels {
            text.push_str(name);
            let mid = text.len();
            text.push_str(value);
            ends.push((mid, text.len()));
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
            text: text.into_boxed_str(),
            ends: ends.into_boxed_slice(),
            fingerprint: Fingerprint(fingerprint),
        })
    }

    pub fn empty() -> Self {
        Self {
            text: Default::default(),
            ends: Default::default(),
            fingerprint: Fingerprint(FNV_OFFSET),
        }
    }

    fn pair(&self, i: usize) -> (&str, &str) {
        let start = if i == 0 { 0 } else { self.ends[i - 1].1 };
        let (mid, end) = self.ends[i];
        (&self.text[start..mid], &self.text[mid..end])
    }

    pub(crate) fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        (0..self.ends.len()).map(|i| self.pair(i))
    }

    pub fn get(&self, name: &str) -> &str {
        let mut range = 0..self.ends.len();
        while !range.is_empty() {
            let i = range.start + range.len() / 2;
            let (key, value) = self.pair(i);
            match key.cmp(name) {
                std::cmp::Ordering::Less => range.start = i + 1,
                std::cmp::Ordering::Greater => range.end = i,
                std::cmp::Ordering::Equal => return value,
            }
        }
        ""
    }

    pub fn fingerprint(&self) -> Fingerprint {
        self.fingerprint
    }

    pub(crate) fn to_map(&self) -> BTreeMap<String, String> {
        self.iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    }

    pub(crate) fn label_map(&self) -> LabelMap {
        LabelMap::from_pairs(self.iter())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_labels_preserve_boundaries_order_and_unicode() {
        let input = BTreeMap::from([
            ("a".to_owned(), "bc".to_owned()),
            ("ab".to_owned(), "c".to_owned()),
            ("地域".to_owned(), "東京🌸".to_owned()),
        ]);
        let labels = LabelSet::new(input.clone()).unwrap();
        assert_eq!(labels.to_map(), input);
        assert_eq!(
            serde_json::to_string(&labels).unwrap(),
            serde_json::to_string(&input).unwrap()
        );
        for (key, value) in input {
            assert_eq!(labels.get(&key), value);
        }
        for key in ["", "aa", "地域別"] {
            assert_eq!(labels.get(key), "");
        }
        assert_eq!(LabelSet::empty().get("a"), "");
    }
}
