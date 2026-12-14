use std::sync::{Arc, LazyLock};

use regex::Regex;
use regex_syntax::hir::{Hir, Look};

use crate::alerts::LabelSet;
use crate::selector::{Selector, SelectorCache};

use super::error::ApiError;

pub(super) struct AlertQuery {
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
        let expensive =
            url::form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes())
                .any(|(name, _)| matches!(name.as_ref(), "filter" | "receiver"));
        if !expensive {
            return Self::parse_params(query, groups, &cache);
        }
        crate::blocking::offload(move || Self::parse_params(query, groups, &cache))
            .await
            .map_err(|_| {
                ApiError::new(
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "query parser failed",
                )
            })?
    }

    fn parse_params(
        query: Option<String>,
        groups: bool,
        cache: &SelectorCache,
    ) -> Result<Self, ApiError> {
        let mut params = Self {
            filters: Vec::new(),
            receiver: None,
            active: true,
            silenced: true,
            inhibited: true,
            muted: true,
        };
        for (name, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
            match name.as_ref() {
                "filter" => params.filters.push(compile_filter(&value, cache)?),
                "receiver" => params.receiver = Some(compile_receiver(&value)?),
                "active" => params.active = parse_bool(&name, &value)?,
                "silenced" => params.silenced = parse_bool(&name, &value)?,
                "inhibited" => params.inhibited = parse_bool(&name, &value)?,
                "muted" if groups => params.muted = parse_bool(&name, &value)?,
                _ => {}
            }
        }
        Ok(params)
    }

    pub(super) fn matches_labels(&self, labels: &LabelSet) -> bool {
        self.filters
            .iter()
            .all(|selector| selector.matches(labels).unwrap_or(false))
    }

    pub(super) fn matches_receiver(&self, name: &str) -> bool {
        self.receiver
            .as_ref()
            .is_none_or(|regex| regex.is_match(name))
    }
}

pub(super) fn parse_bool(name: &str, value: &str) -> Result<bool, ApiError> {
    value
        .parse()
        .map_err(|_| ApiError::bad_request(format!("{name}: expected true or false")))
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
