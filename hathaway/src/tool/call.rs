/// A tool call.
#[cfg_attr(test, derive(Clone))]
#[derive(Debug, Eq, PartialEq)]
pub struct ToolCall<T> {
    id: String,
    value: T,
}

impl<T> ToolCall<T> {
    /// Creates a call.
    pub const fn new(id: String, value: T) -> Self {
        Self { id, value }
    }

    /// Returns an ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Returns a value.
    pub const fn value(&self) -> &T {
        &self.value
    }
}
