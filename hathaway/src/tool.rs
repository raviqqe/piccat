//! A tool.

mod call;
mod error;
mod input;
mod output;

pub use self::{
    call::ToolCall,
    error::ToolError,
    input::{MarketDataInput, OrderResultInput, OrderSubmissionInput, SleepInput, ToolInput},
    output::{OrderResultOutput, ToolOutput},
};
use schemars::JsonSchema;
use std::sync::LazyLock;

/// A tool.
#[derive(Clone, Debug)]
pub struct Tool {
    name: String,
    description: String,
    parameters: Option<serde_json::Value>,
}

impl Tool {
    /// Returns a name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns a description.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// Returns parameters as a JSON schema.
    pub const fn parameters(&self) -> Option<&serde_json::Value> {
        self.parameters.as_ref()
    }

    /// Decomposes a tool into parts.
    pub fn into_parts(self) -> (String, String, Option<serde_json::Value>) {
        (self.name, self.description, self.parameters)
    }
}

/// Tools.
pub static TOOLS: LazyLock<Vec<Tool>> = LazyLock::new(|| {
    vec![
        Tool {
            name: "query_portfolio".into(),
            description: "Query the current portfolio including cash balances by currency and \
                          all positions with contract ID, symbol, quantity, average cost, and \
                          current market value if available."
                .into(),
            parameters: None,
        },
        Tool {
            name: "query_market_data".into(),
            description: "Query the latest market data for a single contract including OHLCV, \
                          bid/ask, volatility, and week-range highs/lows."
                .into(),
            parameters: Some(json_schema::<MarketDataInput>()),
        },
        Tool {
            name: "query_order_result".into(),
            description: "Query the result of a previously submitted order by its UUID. Returns \
                          the order details and its result: pending, fulfilled with fill price, \
                          or failed with error message."
                .into(),
            parameters: Some(json_schema::<OrderResultInput>()),
        },
        Tool {
            name: "submit_order".into(),
            description: "Submit a trade order. The order is validated against risk rules and \
                          submitted to the broker. Returns the order ID on success or a \
                          validation error message."
                .into(),
            parameters: Some(json_schema::<OrderSubmissionInput>()),
        },
        Tool {
            name: "sleep".into(),
            description: "Pause before the next analysis cycle. Use shorter intervals during \
                          volatile markets or when monitoring active positions, and longer \
                          intervals during stable periods."
                .into(),
            parameters: Some(json_schema::<SleepInput>()),
        },
    ]
});

fn json_schema<T: JsonSchema>() -> serde_json::Value {
    let mut value = serde_json::to_value(schemars::schema_for!(T)).expect("schema serialization");

    enforce_strict_schema(&mut value);

    value
}

fn enforce_strict_schema(value: &mut serde_json::Value) {
    if let Some(object) = value.as_object_mut() {
        if object.get("type").and_then(serde_json::Value::as_str) == Some("object") {
            object
                .entry("additionalProperties")
                .or_insert(serde_json::Value::Bool(false));
        }

        if object.get("$ref").is_some() && object.get("description").is_some() {
            object.remove("description");
        }

        for (_, value) in object.iter_mut() {
            enforce_strict_schema(value);
        }
    } else if let Some(array) = value.as_array_mut() {
        for value in array.iter_mut() {
            enforce_strict_schema(value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use insta::assert_snapshot;
    use jsonschema::Draft;

    #[test]
    fn build_definitions() {
        let tools = &*TOOLS;

        assert_eq!(tools.len(), 5);
    }

    #[test]
    fn snapshot_tool_schemas() {
        for tool in &*TOOLS {
            assert_snapshot!(
                tool.name(),
                tool.parameters()
                    .map(|parameters| serde_json::to_string_pretty(parameters).unwrap())
                    .unwrap_or_default()
            );

            assert!(
                tool.parameters()
                    .map(|schema| jsonschema::options()
                        .with_draft(Draft::Draft202012)
                        .build(&schema)
                        .is_ok())
                    .unwrap_or(true)
            );
        }
    }

    #[test]
    fn enforce_strict_on_parameterized_tools() {
        for tool in TOOLS.iter().filter_map(|tool| tool.parameters()) {
            assert_eq!(
                tool.get("additionalProperties"),
                Some(&serde_json::Value::Bool(false)),
            );
        }
    }
}
