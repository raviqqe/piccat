const NAMESPACE: &[&str] = &["interactive_brokers"];

pub fn cache_key(parts: &[&str]) -> String {
    [NAMESPACE, parts].concat().join(":")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_part() {
        assert_eq!(cache_key(&["foo"]), "interactive_brokers:foo");
    }

    #[test]
    fn join_parts() {
        assert_eq!(
            cache_key(&["foo", "bar", "baz"]),
            "interactive_brokers:foo:bar:baz",
        );
    }
}
