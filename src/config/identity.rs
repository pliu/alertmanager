//! Names are qualified once at the configuration boundary.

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
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn team_names_and_node_scopes() {
        for name in ["", "shared", "0db", "Db", "a/b", "../x", "café"] {
            assert!(TeamId::parse(name).is_err());
        }
        let team = TeamId::parse("db-1_west").unwrap();
        let scope = Scope::Team(&team);
        assert_eq!(scope.qualify("page"), "db-1_west/page");
        assert_eq!(Scope::Shared.qualify("page"), "shared/page");
    }
}
