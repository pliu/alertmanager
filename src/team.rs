//! Routing owners shared by configuration, dispatch, silences and storage.

const SHARED: &str = "shared";

#[derive(Debug, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct TeamId(std::sync::Arc<str>);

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
    Only(Scope),
}

impl TeamFilter {
    pub fn parse(value: &str) -> Result<Self, &'static str> {
        match value {
            "" => Ok(Self::All),
            name => name.parse().map(Self::Only),
        }
    }

    pub fn matches(&self, owner: Option<&TeamId>) -> bool {
        match self {
            Self::All => true,
            Self::Only(scope) => scope.team_id() == owner,
        }
    }
}

/// A single routing owner. "shared" addresses only the general fallback.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum Scope {
    Shared,
    Team(TeamId),
}

impl Scope {
    pub(crate) fn for_team(team: Option<&TeamId>) -> Self {
        team.cloned().map_or(Self::Shared, Self::Team)
    }

    pub(crate) fn team_id(&self) -> Option<&TeamId> {
        match self {
            Self::Shared => None,
            Self::Team(id) => Some(id),
        }
    }

    pub fn name(&self) -> &str {
        match self {
            Self::Team(id) => id.as_str(),
            Self::Shared => SHARED,
        }
    }

    pub(crate) fn qualify(&self, name: &str) -> String {
        format!("{}/{name}", self.name())
    }
}

impl std::str::FromStr for Scope {
    type Err = &'static str;
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            SHARED => Ok(Self::Shared),
            _ => TeamId::parse(name).map(Self::Team),
        }
    }
}

impl serde::Serialize for Scope {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.name())
    }
}

impl<'de> serde::Deserialize<'de> for Scope {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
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
        let scope = Scope::Team(team);
        assert_eq!(scope.qualify("page"), "db-1_west/page");
        assert_eq!(Scope::Shared.qualify("page"), "shared/page");
    }
}
