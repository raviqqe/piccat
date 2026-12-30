//! A JSON object with unique names.

use alloc::collections::BTreeSet;
use core::{
    fmt::{self, Formatter},
    marker::PhantomData,
};
use serde::{
    Deserialize, Deserializer,
    de::{
        DeserializeSeed, Error, IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer,
    },
};

/// A JSON object with unique names.
pub struct UniqueObject<T>(T);

impl<T> UniqueObject<T> {
    /// Converts an object into a value.
    pub fn into_value(self) -> T {
        self.0
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for UniqueObject<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(UniqueObjectVisitor(PhantomData))
    }
}

struct UniqueObjectVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for UniqueObjectVisitor<T> {
    type Value = UniqueObject<T>;

    fn expecting(&self, formatter: &mut Formatter) -> fmt::Result {
        formatter.write_str("an object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        T::deserialize(MapAccessDeserializer::new(UniqueMapAccess {
            map,
            names: Default::default(),
        }))
        .map(UniqueObject)
    }
}

struct UniqueMapAccess<A> {
    map: A,
    names: BTreeSet<String>,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for UniqueMapAccess<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Self::Error> {
        self.map
            .next_key::<String>()?
            .map(|name| {
                if self.names.insert(name.clone()) {
                    seed.deserialize(name.into_deserializer())
                } else {
                    Err(Error::custom("duplicate name"))
                }
            })
            .transpose()
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, Self::Error> {
        self.map.next_value_seed(seed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::from_str;

    #[derive(Debug, Deserialize, Eq, PartialEq)]
    struct Foo {
        bar: u64,
    }

    fn parse(json: &str) -> Option<Foo> {
        from_str::<UniqueObject<Foo>>(json)
            .ok()
            .map(UniqueObject::into_value)
    }

    #[test]
    fn parse_object() {
        assert_eq!(parse(r#"{"bar":42}"#), Some(Foo { bar: 42 }));
    }

    #[test]
    fn parse_unknown_name() {
        assert_eq!(parse(r#"{"bar":42,"baz":[]}"#), Some(Foo { bar: 42 }));
    }

    #[test]
    fn reject_duplicate_name() {
        for json in [
            r#"{"bar":42,"bar":42}"#,
            r#"{"bar":42,"baz":1,"baz":2}"#,
            r#"{"bar":42,"baz":1,"b\u0061z":2}"#,
        ] {
            assert_eq!(parse(json), None);
        }
    }

    #[test]
    fn reject_other_value() {
        for json in ["[42]", "42", r#""foo""#, "null"] {
            assert_eq!(parse(json), None);
        }
    }
}
