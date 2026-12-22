use std::sync::Arc;

use regex::Regex;
use regex_syntax::hir::{Hir, Look};

use crate::alerts::LabelSet;
use crate::selector::{Selector, SelectorCache};
use crate::team::{Scope, TeamFilter};

use super::error::ApiError;

pub(super) struct AlertQuery {
    pub(super) team: TeamFilter,
    node: Option<String>,
    filters: Vec<Arc<Selector>>,
    receiver: Option<Regex>,
    pub(super) active: bool,
    pub(super) silenced: bool,
    pub(super) inhibited: bool,
    pub(super) muted: bool,
}

impl AlertQuery {
    pub(super) async fn parse(
        query: Option<String>,
        groups: bool,
        cache: Arc<SelectorCache>,
    ) -> Result<Self, ApiError> {
        let query = query.unwrap_or_default();
        let mut team = None;
        let mut receiver = None;
        let mut params = Self {
            team: TeamFilter::All,
            node: None,
            filters: Vec::new(),
            receiver: None,
            active: true,
            silenced: true,
            inhibited: true,
            muted: true,
        };
        for (name, value) in url::form_urlencoded::parse(query.as_bytes()) {
            match name.as_ref() {
                "filter" => {
                    let selector = match cache.get(&value) {
                        Some(hit) => hit,
                        None => {
                            let cache = cache.clone();
                            let source = value.into_owned();
                            offload(move || compile_filter(&source, &cache)).await?
                        }
                    };
                    params.filters.push(selector);
                }
                "receiver" => {
                    if receiver.replace(value).is_some() {
                        return Err(ApiError::bad_request("receiver: expected a single value"));
                    }
                }
                "active" => params.active = parse_bool(&name, &value)?,
                "silenced" => params.silenced = parse_bool(&name, &value)?,
                "inhibited" => params.inhibited = parse_bool(&name, &value)?,
                "muted" if groups => params.muted = parse_bool(&name, &value)?,
                "team" => set_team(&mut team, &value)?,
                "node" if groups => params.node = (!value.is_empty()).then(|| value.into_owned()),
                _ => {}
            }
        }
        if let Some(pattern) = receiver.filter(|p| !p.is_empty()) {
            let source = pattern.into_owned();
            params.receiver = Some(offload(move || compile_receiver(&source)).await?);
        }
        params.team = team.unwrap_or_default();
        Ok(params)
    }

    pub(super) fn matches_route(&self, route: &crate::dispatch::Route) -> bool {
        let team = route.team.as_ref();
        self.team.matches(team)
            && self.node.as_deref().is_none_or(|node| {
                // A qualified name distinguishes same-named nodes in the all-teams view.
                match node.split_once('/') {
                    Some((owner, name)) => {
                        owner == Scope::for_team(team).name() && name == route.name
                    }
                    None => node == route.name,
                }
            })
    }

    pub(super) fn matches_labels(&self, labels: &LabelSet) -> bool {
        if self.filters.is_empty() {
            return true;
        }
        let map = labels.label_map();
        self.filters
            .iter()
            .all(|selector| selector.matches_map(&map).unwrap_or(false))
    }

    pub(super) fn matches_receivers<'a>(
        &self,
        mut names: impl Iterator<Item = &'a String>,
    ) -> bool {
        self.receiver
            .as_ref()
            .is_none_or(|regex| names.any(|name| regex.is_match(name)))
    }
}

fn set_team(team: &mut Option<TeamFilter>, value: &str) -> Result<(), ApiError> {
    if team.is_some() {
        return Err(ApiError::bad_request("team: expected a single value"));
    }
    *team = Some(
        TeamFilter::parse(value)
            .map_err(|error| ApiError::bad_request(format!("team: {error}")))?,
    );
    Ok(())
}

pub(super) fn team_filter(query: Option<&str>) -> Result<TeamFilter, ApiError> {
    let mut team = None;
    for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
        if name == "team" {
            set_team(&mut team, &value)?;
        }
    }
    Ok(team.unwrap_or_default())
}

pub(super) fn parse_bool(name: &str, value: &str) -> Result<bool, ApiError> {
    value
        .parse()
        .map_err(|_| ApiError::bad_request(format!("{name}: expected true or false")))
}

async fn offload<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    crate::blocking::INTERACTIVE.run(work).await.map_err(|_| {
        ApiError::new(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "query parser failed",
        )
    })?
}

fn compile_receiver(source: &str) -> Result<Regex, ApiError> {
    if source.len() > 4096 {
        return Err(ApiError::bad_request(
            "receiver: maximum pattern length is 4096 bytes",
        ));
    }
    let pattern = regex_syntax::parse(source)
        .map_err(|error| ApiError::bad_request(format!("receiver: {error}")))?;
    let anchored = Hir::concat(vec![Hir::look(Look::Start), pattern, Hir::look(Look::End)]);
    regex::RegexBuilder::new(&anchored.to_string())
        .size_limit(1024 * 1024)
        .build()
        .map_err(|error| ApiError::bad_request(format!("receiver: {error}")))
}

fn compile_filter(source: &str, cache: &SelectorCache) -> Result<Arc<Selector>, ApiError> {
    cache
        .compile(source)
        .map_err(|error| ApiError::bad_request(format!("filter: {error}")))
}
