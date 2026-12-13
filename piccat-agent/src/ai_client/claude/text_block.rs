use alloc::string::String;
use serde::Deserialize;

#[derive(Debug, Deserialize)]
pub struct TextBlock {
    text: String,
}

impl TextBlock {
    pub fn text(&self) -> &str {
        &self.text
    }
}
