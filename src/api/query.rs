use std::sync::{Arc, LazyLock};

use regex::Regex;
use regex_syntax::hir::{Hir, Look};

use crate::alerts::LabelSet;
use crate::config::{Scope, TeamFilter};
use crate::selector::{Selector, SelectorCache};

use super::error::ApiError;

pub(super) struct AlertQuery {
    team: TeamFilter,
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
                    params.receiver = if value.is_empty() {
                        None
                    } else {
                        let source = value.into_owned();
                        Some(offload(move || compile_receiver(&source)).await?)
                    };
                }
                "active" => params.active = parse_bool(&name, &value)?,
                "silenced" => params.silenced = parse_bool(&name, &value)?,
                "inhibited" => params.inhibited = parse_bool(&name, &value)?,
                "muted" if groups => params.muted = parse_bool(&name, &value)?,
                "team" if groups => set_team(&mut team, &value)?,
                "node" if groups => params.node = (!value.is_empty()).then(|| value.into_owned()),
                _ => {}
            }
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
        self.filters
            .iter()
            .all(|selector| selector.matches(labels).unwrap_or(false))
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
    crate::blocking::offload(work).await.map_err(|_| {
        ApiError::new(
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            "query parser failed",
        )
    })?
}

fn compile_receiver(source: &str) -> Result<Regex, ApiError> {
    let pattern = regex_syntax::parse(source)
        .map_err(|error| ApiError::bad_request(format!("receiver: {error}")))?;
    let anchored = Hir::concat(vec![Hir::look(Look::Start), pattern, Hir::look(Look::End)]);
    Regex::new(&anchored.to_string())
        .map_err(|error| ApiError::bad_request(format!("receiver: {error}")))
}

fn compile_filter(source: &str, cache: &SelectorCache) -> Result<Arc<Selector>, ApiError> {
    static LEGACY_MATCHER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^\s*\{?\s*[a-zA-Z_][a-zA-Z0-9_]*\s*(?:=~|!~|!=|=)[^=]")
            .expect("valid matcher pattern")
    });
    cache.compile(source).map_err(|error| {
        let mut message = format!("filter: {error}");
        if LEGACY_MATCHER.is_match(source) {
            message.push_str(r#". Use a CEL selector such as labels.team == "db""#);
        }
        ApiError::bad_request(message)
    })
}
