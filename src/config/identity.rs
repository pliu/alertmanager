//! Names are qualified once at the configuration boundary.
use std::collections::BTreeSet;

const SHARED: &str = "shared";

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, serde::Serialize)]
#[serde(transparent)]
pub struct TeamId(String);

impl TeamId {
    pub fn parse(name: &str) -> Result<Self, &'static str> {
        let mut bytes = name.bytes();
        if name == SHARED
            || !bytes.next().is_some_and(|c| c.is_ascii_lowercase())
            || !bytes
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'-' | b'_'))
        {
            return Err("expected a team ID matching [a-z][a-z0-9_-]* other than shared");
        }
        Ok(Self(name.into()))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for TeamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Ownership of routing trees and their groups, independent of the receiver.
#[derive(Default)]
pub(crate) enum TeamFilter {
    #[default]
    All,
    General,
    Team(TeamId),
}

impl TeamFilter {
    pub fn parse(value: &str) -> Result<Self, &'static str> {
        match value {
            "" => Ok(Self::All),
            SHARED => Ok(Self::General),
            name => TeamId::parse(name).map(Self::Team),
        }
    }

    pub fn matches(&self, owner: Option<&TeamId>) -> bool {
        match self {
            Self::All => true,
            Self::General => owner.is_none(),
            Self::Team(id) => owner == Some(id),
        }
    }
}

#[derive(Clone, Copy)]
pub enum Scope<'a> {
    Shared,
    Team(&'a TeamId),
}

impl<'a> Scope<'a> {
    pub(crate) fn for_team(team: Option<&'a TeamId>) -> Self {
        team.map_or(Self::Shared, Self::Team)
    }

    pub(crate) fn name(self) -> &'a str {
        match self {
            Self::Team(id) => id.as_str(),
            Self::Shared => SHARED,
        }
    }

    pub(crate) fn qualify(self, name: &str) -> String {
        format!("{}/{name}", self.name())
    }

    pub(crate) fn local_name(self, name: &str) -> Option<&str> {
        name.strip_prefix(self.name())?.strip_prefix('/')
    }

    pub fn definition(self, name: &str) -> Result<String, &'static str> {
        if name.is_empty()
            || name.trim() != name
            || name.chars().any(char::is_control)
            || name.contains('/')
        {
            return Err("expected a nonempty bare receiver name");
        }
        Ok(self.qualify(name))
    }

    pub fn resolve(self, name: &str, available: &BTreeSet<String>) -> Result<String, &'static str> {
        let key = match (self, Self::Shared.local_name(name)) {
            (Self::Team(_), Some(bare)) => Self::Shared.definition(bare)?,
            _ => self.definition(name)?,
        };
        if !available.contains(&key) {
            return Err("undefined receiver");
        }
        Ok(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn team_names_and_receiver_scopes() {
        for name in ["", "shared", "0db", "Db", "a/b", "../x", "café"] {
            assert!(TeamId::parse(name).is_err());
        }
        let team = TeamId::parse("db-1_west").unwrap();
        let scope = Scope::Team(&team);
        let names = [
            "db-1_west/page",
            "other/page",
            "shared/page",
            "shared/audit",
        ]
        .map(String::from)
        .into();
        assert_eq!(scope.resolve("page", &names), Ok("db-1_west/page".into()));
        assert_eq!(
            scope.resolve("shared/page", &names),
            Ok("shared/page".into())
        );
        assert_eq!(
            Scope::Shared.resolve("page", &names),
            Ok("shared/page".into())
        );
        for name in [
            "",
            "other/page",
            "db-1_west/page",
            "shared/",
            "shared/x/y",
            "audit",
            "missing",
        ] {
            assert!(scope.resolve(name, &names).is_err());
        }
        let other = TeamId::parse("other").unwrap();
        assert_eq!(
            Scope::Team(&other).resolve("page", &names),
            Ok("other/page".into())
        );
        assert!(scope.definition("shared/page").is_err());
        for name in [
            "shared/page",
            "other/page",
            "missing",
            " page",
            "page ",
            "a\nb",
        ] {
            assert!(Scope::Shared.resolve(name, &names).is_err(), "{name:?}");
        }
    }
}
