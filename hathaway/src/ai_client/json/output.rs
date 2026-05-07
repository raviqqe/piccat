//! A tool output in JSON.

/// A tool output in JSON.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, PartialEq, Eq)]
pub struct JsonToolOutput {
    id: String,
    value: String,
}

impl JsonToolOutput {
    /// Creates a tool output.
    pub const fn new(id: String, value: String) -> Self {
        Self { id, value }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a value.
    pub fn value(&self) -> &str {
        &self.value
    }
}
