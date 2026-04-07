//! A tool input in JSON.

/// A tool input in JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonToolInput {
    id: String,
    name: String,
    arguments: String,
}

impl JsonToolInput {
    /// Creates a tool input.
    pub const fn new(id: String, name: String, arguments: String) -> Self {
        Self {
            id,
            name,
            arguments,
        }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns arguments.
    pub fn arguments(&self) -> &str {
        &self.arguments
    }
}
