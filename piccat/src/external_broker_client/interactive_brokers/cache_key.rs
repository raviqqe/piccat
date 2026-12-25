const NAMESPACE: &[&str] = &["interactive_brokers"];

pub fn cache_key(parts: &[&str]) -> String {
    [NAMESPACE, parts].concat().join(":")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_key_with_one_part() {
        assert_eq!(cache_key(&["foo"]), "interactive_brokers:foo");
    }

    #[test]
    fn build_key_with_multiple_parts() {
        assert_eq!(
            cache_key(&["foo", "bar", "baz"]),
            "interactive_brokers:foo:bar:baz",
        );
    }
}
