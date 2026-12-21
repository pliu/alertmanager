//! HTTP identity and permissions. Resolve against the same configuration
//! generation as the data being returned, including during a reload.
use crate::{config::Config, team::Scope};
use axum::{
    extract::FromRequestParts,
    http::{
        HeaderMap, Method, StatusCode,
        header::{HOST, ORIGIN},
        request::Parts,
    },
};
use std::collections::BTreeSet;

#[derive(Clone)]
pub(crate) struct TrustedProxy;

#[derive(Default)]
pub(crate) struct Principal {
    name: Option<String>,
    groups: BTreeSet<String>,
}

impl<S: Sync> FromRequestParts<S> for Principal {
    type Rejection = StatusCode;

    async fn from_request_parts(parts: &mut Parts, _: &S) -> Result<Self, StatusCode> {
        if parts.extensions.get::<TrustedProxy>().is_none() {
            return Ok(Self::default());
        }
        let headers = &parts.headers;
        if !matches!(parts.method, Method::GET | Method::HEAD) && !same_origin(headers) {
            return Err(StatusCode::FORBIDDEN);
        }
        let mut names = headers.get_all("x-forwarded-email").iter();
        let name = names
            .next()
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.trim().is_empty() && !s.contains(',') && names.next().is_none())
            .ok_or(StatusCode::UNAUTHORIZED)?;
        let mut groups = BTreeSet::new();
        for header in headers.get_all("x-forwarded-groups") {
            let text = header.to_str().map_err(|_| StatusCode::UNAUTHORIZED)?;
            groups.extend(
                text.split(',')
                    .map(str::trim)
                    .filter(|g| !g.is_empty())
                    .map(str::to_owned),
            );
        }
        Ok(Self {
            name: Some(name.to_owned()),
            groups,
        })
    }
}

#[derive(serde::Serialize)]
pub(crate) struct Access {
    pub user: Option<String>,
    pub admin: bool,
    pub writable: BTreeSet<Scope>,
}

impl Principal {
    pub fn access(self, config: &Config) -> Result<Access, StatusCode> {
        // Standalone development mode ignores forwarded headers. Never
        // silently bypass configured access rules without an identity.
        if self.name.is_none()
            && (config.admin_groups.is_some()
                || config.owner_groups.is_some()
                || config.teams.values().any(|t| t.owner_groups().is_some()))
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
        let member = |groups: &BTreeSet<String>| !self.groups.is_disjoint(groups);
        let mut access = Access {
            admin: self.name.is_none() || config.admin_groups.as_ref().is_some_and(member),
            user: self.name,
            writable: BTreeSet::new(),
        };
        let mut add = |scope: Scope, owners: Option<&BTreeSet<String>>| {
            if access.admin || owners.is_some_and(member) {
                access.writable.insert(scope);
            }
        };
        add(Scope::Shared, config.owner_groups.as_ref());
        for (team, tree) in &config.teams {
            add(Scope::Team(team.clone()), tree.owner_groups());
        }
        Ok(access)
    }
}

impl Access {
    pub fn owns(&self, team: &Scope) -> bool {
        self.admin || self.writable.contains(team)
    }
}

// Allow non-browser clients. Reject browser submissions
// from other sites, including form posts that need no CORS preflight.
fn same_origin(headers: &HeaderMap) -> bool {
    if let Some(site) = headers.get("sec-fetch-site")
        && site != "same-origin"
        && site != "none"
    {
        return false;
    }
    let Some(origin) = headers.get(ORIGIN) else {
        return true;
    };
    let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Ok(origin) = origin.to_str() else {
        return false;
    };
    ["http://", "https://"].iter().any(|scheme| {
        origin
            .strip_prefix(scheme)
            .is_some_and(|authority| authority.eq_ignore_ascii_case(host))
    })
}
