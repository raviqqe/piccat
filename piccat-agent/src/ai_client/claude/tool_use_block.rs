use alloc::string::String;
use serde::Deserialize;
use serde_json::Value;

#[derive(Debug, Deserialize)]
pub struct ToolUseBlock {
    id: String,
    name: String,
    input: Value,
}

impl ToolUseBlock {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub const fn input(&self) -> &Value {
        &self.input
    }
}
