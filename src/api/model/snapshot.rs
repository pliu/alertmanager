//! NDJSON contract. Consumers can project just the indexed fields while the
//! server serializes pinned alerts. Legacy streams omit revisions and the header.
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const GENERATION_HEADER: &str = "x-alertmanager-snapshot-v1";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertRow<F> {
    #[serde(flatten)]
    pub fields: F,
    #[serde(default)]
    pub snapshot_revision: Option<u64>,
}

#[derive(Deserialize)]
pub struct IndexFields<'a> {
    pub fingerprint: &'a str,
    pub labels: LabelFlags,
}

#[derive(Deserialize)]
pub struct LabelFlags {
    pub synthetic: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Membership<T> {
    pub members: Vec<T>,
    #[serde(default)]
    pub member_revisions: Vec<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupRow<'a> {
    pub node: String,
    pub alert_count: usize,
    #[serde(flatten, borrow)]
    pub membership: Membership<&'a str>,
}

impl GroupRow<'_> {
    pub fn valid(&self, generation: Option<Uuid>) -> bool {
        self.alert_count == self.membership.members.len()
            && self.membership.member_revisions.len()
                == if generation.is_some() {
                    self.alert_count
                } else {
                    0
                }
            && self
                .membership
                .members
                .iter()
                .all(|id| u64::from_str_radix(id, 16).is_ok())
    }
}
