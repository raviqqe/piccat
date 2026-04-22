//! An AI response.

/// An AI response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AiResponse<T> {
    text: String,
    inputs: Vec<T>,
}

impl<T> AiResponse<T> {
    /// Creates a response.
    pub const fn new(text: String, inputs: Vec<T>) -> Self {
        Self { text, inputs }
    }

    /// Returns a text.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns inputs.
    pub fn inputs(&self) -> &[T] {
        &self.inputs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_with_text_and_inputs() {
        let response = AiResponse::new("hello".into(), vec![1, 2, 3]);

        assert_eq!(response.text(), "hello");
        assert_eq!(response.inputs(), &[1, 2, 3]);
    }

    #[test]
    fn create_default() {
        let response = AiResponse::<u32>::default();

        assert_eq!(response.text(), "");
        assert!(response.inputs().is_empty());
    }
}
