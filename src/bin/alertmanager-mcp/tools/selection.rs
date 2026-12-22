//! Query only cached data. No MCP handlers or upstream requests.
use super::{AlertFilter, AlertState, Alerts, Answer, Groups, MAX_DATA, Page};
use crate::cache::{Cache, Data, Source};
use serde_json::{Value, json};
use tokio::time::Instant;

pub(super) fn matches(filter: &Option<String>, value: &Value) -> bool {
    filter.as_ref().is_none_or(|f| value == f)
}

impl AlertFilter {
    fn validate(&self) -> Result<(), &'static str> {
        if self.labels.as_ref().is_some_and(|labels| labels.len() > 16) {
            return Err("Use at most 16 exact label filters.");
        }
        Ok(())
    }

    fn matches(&self, alert: &Value) -> bool {
        (self.include_synthetic || alert["labels"]["synthetic"] != "true")
            && matches(&self.fingerprint, &alert["fingerprint"])
            && self.labels.as_ref().is_none_or(|labels| {
                labels
                    .iter()
                    .all(|(key, value)| alert["labels"][key] == *value)
            })
            && self.state.as_ref().is_none_or(|state| {
                alert["status"]["state"]
                    == match state {
                        AlertState::Active => "active",
                        AlertState::Suppressed => "suppressed",
                    }
            })
    }
}

// A joined member inherits the group's route, including its receiver keys.
// The alert cache carries the union across all matching teams.
fn route_receivers(group: &Value) -> Value {
    Value::Array(
        group["receivers"]
            .as_object()
            .into_iter()
            .flat_map(|map| map.keys())
            .map(|name| json!({"name": name}))
            .collect(),
    )
}

impl Groups {
    // The two streams are refreshed independently. Keep one immutable alert
    // generation throughout the query and report any unmatched references.
    fn join(
        &self,
        group: &Value,
        alerts: &Data,
        group_generation: Option<uuid::Uuid>,
        limit: usize,
        deadline: Instant,
        partial: &mut bool,
    ) -> Result<Option<Value>, &'static str> {
        let Data::Rows {
            rows,
            index,
            total,
            generation,
        } = alerts
        else {
            return Err("Missing alert index");
        };
        if group_generation != *generation {
            *partial = true;
            return Ok(None);
        }
        *partial |= rows.len() < *total;
        let offset = self.member_offset.unwrap_or_default();
        let mut count = 0;
        let mut members = Vec::new();
        let mut bytes = 0;
        let mut full = false;
        let mut receivers = None;
        for (i, member) in group["members"]
            .as_array()
            .ok_or("Missing group members")?
            .iter()
            .enumerate()
        {
            if Instant::now() >= deadline {
                return Err("Query timed out");
            }
            if !matches(&self.alerts.fingerprint, member) {
                continue;
            }
            let id = member.as_str().ok_or("Missing member fingerprint")?;
            let fp = u64::from_str_radix(id, 16).map_err(|_| "Invalid fingerprint")?;
            let Some(indexed) = index.get(&fp) else {
                *partial = true;
                continue;
            };
            if group["memberRevisions"][i].as_u64() != indexed.revision {
                *partial = true;
                continue;
            }
            let pos = indexed.position;
            if indexed.synthetic && !self.alerts.include_synthetic {
                continue;
            }
            let suppressed = &group["suppression"][id];
            if let Some(state) = &self.alerts.state
                && matches!(state, AlertState::Active) != suppressed.is_null()
            {
                continue;
            }
            let include = count >= offset && members.len() < limit && !full;
            if include || self.alerts.labels.is_some() {
                let mut alert: Value =
                    serde_json::from_str(rows[pos].get()).map_err(|_| "Invalid cached alert")?;
                if self
                    .alerts
                    .labels
                    .as_ref()
                    .is_some_and(|labels| labels.iter().any(|(k, v)| alert["labels"][k] != *v))
                {
                    continue;
                }
                if include {
                    alert["receivers"] = receivers
                        .get_or_insert_with(|| route_receivers(group))
                        .clone();
                    alert["status"] = if suppressed.is_null() {
                        json!({"state":"active","silencedBy":[],"inhibitedBy":[],"mutedBy":[]})
                    } else {
                        suppressed.clone()
                    };
                    bytes += alert.to_string().len() + 1;
                    if bytes > MAX_DATA / 2 && !members.is_empty() {
                        full = true;
                    } else {
                        members.push(alert);
                    }
                }
            }
            count += 1;
        }
        if count == 0 {
            return Ok(None);
        }
        let mut result = Value::Object(
            group
                .as_object()
                .ok_or("Invalid group")?
                .iter()
                .filter(|(k, _)| {
                    !matches!(k.as_str(), "members" | "memberRevisions" | "suppression")
                })
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        result["matchingAlertCount"] = json!(count);
        let end = offset.saturating_add(members.len());
        result["nextMemberOffset"] = json!((end < count).then_some(end));
        result["alerts"] = Value::Array(members);
        Ok(Some(result))
    }
}

impl Page {
    pub(super) fn select(
        &self,
        data: &Data,
        deadline: Instant,
        mut select: impl FnMut(&Value) -> Option<Value>,
    ) -> Answer {
        self.try_select(data, deadline, None, |item| Ok(select(item)))
    }

    fn try_select(
        &self,
        data: &Data,
        deadline: Instant,
        fingerprint: Option<&str>,
        mut select: impl FnMut(&Value) -> Result<Option<Value>, &'static str>,
    ) -> Answer {
        let limit = self.limit.unwrap_or(50);
        if !(1..=200).contains(&limit) {
            return Err("limit must be 1–200");
        }
        let offset = self.offset.unwrap_or_default();
        let mut skipped = 0;
        let mut items = vec![];
        let mut size = 0;
        let mut next = None;
        use std::borrow::Cow;
        let rows: Box<dyn Iterator<Item = Result<Cow<'_, Value>, &'static str>> + '_> = match data {
            Data::Json(value) => Box::new(
                value
                    .as_array()
                    .ok_or("Invalid list snapshot")?
                    .iter()
                    .map(|v| Ok(Cow::Borrowed(v))),
            ),
            Data::Rows { rows, index, .. } => {
                // Exact alert lookups need only one candidate. Keep the same
                // predicate, paging, timeout and response budget checks below.
                let candidates = match fingerprint {
                    None => rows.as_slice(),
                    Some(id) => u64::from_str_radix(id, 16)
                        .ok()
                        .and_then(|fp| index.get(&fp))
                        .and_then(|hit| rows.get(hit.position))
                        .map(std::slice::from_ref)
                        .unwrap_or_default(),
                };
                Box::new(candidates.iter().map(|raw| {
                    serde_json::from_str(raw.get())
                        .map(Cow::Owned)
                        .map_err(|_| "Invalid cached row")
                }))
            }
        };
        for item in rows {
            if Instant::now() >= deadline {
                return Err("Query timed out");
            }
            let Some(row) = select(item?.as_ref())? else {
                continue;
            };
            if skipped < offset {
                skipped += 1;
                continue;
            }
            size += row.to_string().len() + 1;
            if items.len() == limit || size > MAX_DATA - 256 {
                if items.is_empty() {
                    return Err("One result exceeds the byte limit. Narrow your filters.");
                }
                next = Some(offset + items.len());
                break;
            }
            items.push(row);
        }
        Ok(json!({"items":items,"nextOffset":next}))
    }
}

impl Alerts {
    pub(super) fn select(&self, data: &Data, deadline: Instant) -> Answer {
        self.alerts.validate()?;
        let mut result = self.page.try_select(
            data,
            deadline,
            self.alerts.fingerprint.as_deref(),
            |alert| {
                let receiver = self.alerts.receiver.as_ref().is_none_or(|name| {
                    alert["receivers"]
                        .as_array()
                        .is_some_and(|list| list.iter().any(|r| r["name"] == *name))
                });
                Ok((receiver && self.alerts.matches(alert)).then(|| alert.clone()))
            },
        )?;
        result["statusScope"] = json!("global");
        result["receiverScope"] = json!("global");
        Ok(result)
    }
}

impl Groups {
    pub(super) fn select(&self, data: &Data, deadline: Instant, cache: &Cache) -> Answer {
        self.alerts.validate()?;
        let limit = self.member_limit.unwrap_or(16);
        if !(1..=50).contains(&limit) {
            return Err("member_limit must be 1–50");
        }
        let linked = matches!(data, Data::Rows { .. })
            .then(|| cache.get(Source::Alerts))
            .transpose()?;
        let mut partial = false;
        let mut result = self.page.try_select(data, deadline, None, |group| {
            let owner = group["team"].as_str().unwrap_or("shared");
            if self.team.as_ref().is_some_and(|t| t != owner)
                || !matches(&self.node, &group["node"])
                || !matches(&self.group_key, &group["groupKey"])
                || self
                    .alerts
                    .receiver
                    .as_ref()
                    .is_some_and(|r| group["receivers"].get(r).is_none())
            {
                return Ok(None);
            }
            if let (Some(alerts), Data::Rows { generation, .. }) = (&linked, data) {
                return self.join(
                    group,
                    &alerts.data,
                    *generation,
                    limit,
                    deadline,
                    &mut partial,
                );
            }
            // Legacy upstream arrays already include the complete members.
            let receivers = route_receivers(group);
            let mut group = group.clone();
            let members = group["alerts"]
                .as_array_mut()
                .ok_or("Missing group members")?;
            members.retain(|alert| self.alerts.matches(alert));
            if members.is_empty() {
                return Ok(None);
            }
            let count = members.len();
            let start = self.member_offset.unwrap_or_default().min(count);
            let end = (start + limit).min(count);
            members.truncate(end);
            members.drain(..start);
            for member in members {
                member["receivers"] = receivers.clone();
            }
            group["matchingAlertCount"] = json!(count);
            group["nextMemberOffset"] = json!((end < count).then_some(end));
            Ok(Some(group))
        })?;
        result["statusScope"] = json!("route");
        result["receiverScope"] = json!("route");
        if let Some(alerts) = linked {
            result["alertsSnapshotAt"] = json!(alerts.captured);
            result["alertsStale"] = json!(alerts.stale);
            result["membersPartial"] = json!(partial);
            result["revisionChecked"] = json!(matches!(
                data,
                Data::Rows {
                    generation: Some(_),
                    ..
                }
            ));
        }
        Ok(result)
    }
}

#[test]
fn exact_index_lookups_skip_other_rows_and_keep_filters_and_offsets() {
    use crate::cache::IndexedAlert;
    let data = Data::Rows {
        rows: ["1", "2", "3"]
            .map(|id| {
                serde_json::value::to_raw_value(&json!({
                    "fingerprint":id, "labels":{"synthetic":if id=="2" {"true"} else {"false"}}
                }))
                .unwrap()
            })
            .to_vec(),
        total: 3,
        generation: None,
        index: (1..=3)
            .map(|id| {
                (
                    id,
                    IndexedAlert {
                        position: id as usize - 1,
                        synthetic: id == 2,
                        revision: None,
                    },
                )
            })
            .collect(),
    };
    let deadline = Instant::now() + std::time::Duration::from_secs(1);
    for (id, count) in [("1", 1), ("2", 0), ("3", 1), ("4", 0)] {
        let q: Alerts = serde_json::from_value(json!({"fingerprint":id})).unwrap();
        let mut visited = 0;
        q.page
            .try_select(&data, deadline, Some(id), |_| {
                visited += 1;
                Ok(None)
            })
            .unwrap();
        assert_eq!(visited, usize::from(id != "4"));
        assert_eq!(
            q.select(&data, deadline).unwrap()["items"]
                .as_array()
                .unwrap()
                .len(),
            count
        );
    }
    let query = |value| {
        serde_json::from_value::<Alerts>(value)
            .unwrap()
            .select(&data, deadline)
            .unwrap()["items"]
            .clone()
    };
    assert_eq!(query(json!({"fingerprint":"1","offset":1})), json!([]));
    assert_eq!(
        query(json!({"fingerprint":"1","labels":{"env":"prod"}})),
        json!([])
    );
    assert_eq!(
        query(json!({"fingerprint":"2","include_synthetic":true}))[0]["fingerprint"],
        "2"
    );
}
