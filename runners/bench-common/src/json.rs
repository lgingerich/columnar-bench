use std::borrow::Cow;
use std::fmt;

use serde::de::{DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor};

/// Extract a UTF-8 string value at a nested JSON object key path without allocating
/// an intermediate `serde_json::Value` tree.
///
/// Returns `None` if the input is invalid JSON, any intermediate key is missing or
/// not a JSON object, or the leaf value is not a JSON string (e.g. `null`, number,
/// boolean, array, or object).
pub fn extract_json_str(json: &str, path: &[&str]) -> Option<String> {
    let mut de = serde_json::Deserializer::from_str(json);
    StrPathSeed(path).deserialize(&mut de).ok().flatten()
}

/// Extract an `i64` integer value at a nested JSON object key path without allocating
/// an intermediate `serde_json::Value` tree.
///
/// Returns `None` if the input is invalid JSON, any intermediate key is missing or
/// not a JSON object, or the leaf value is not an integer fitting in `i64`.
pub fn extract_json_int(json: &str, path: &[&str]) -> Option<i64> {
    let mut de = serde_json::Deserializer::from_str(json);
    IntPathSeed(path).deserialize(&mut de).ok().flatten()
}

struct StrPathSeed<'a>(&'a [&'a str]);

impl<'de, 'a> DeserializeSeed<'de> for StrPathSeed<'a> {
    type Value = Option<String>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if self.0.is_empty() {
            deserializer.deserialize_any(StrLeafVisitor)
        } else {
            deserializer.deserialize_any(StrMapVisitor(self.0))
        }
    }
}

struct StrLeafVisitor;

impl<'de> Visitor<'de> for StrLeafVisitor {
    type Value = Option<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Some(v.to_owned()))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(Some(v))
    }

    fn visit_bool<E>(self, _v: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E>(self, _v: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E>(self, _v: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct StrMapVisitor<'a>(&'a [&'a str]);

impl<'de, 'a> Visitor<'de> for StrMapVisitor<'a> {
    type Value = Option<String>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let target = self.0[0];
        let rest = &self.0[1..];
        let mut found = None;
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            if found.is_none() && key == target {
                found = map.next_value_seed(StrPathSeed(rest))?;
            } else {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(found)
    }

    fn visit_bool<E>(self, _v: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E>(self, _v: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E>(self, _v: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_str<E>(self, _v: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct IntPathSeed<'a>(&'a [&'a str]);

impl<'de, 'a> DeserializeSeed<'de> for IntPathSeed<'a> {
    type Value = Option<i64>;

    fn deserialize<D>(self, deserializer: D) -> Result<Self::Value, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        if self.0.is_empty() {
            deserializer.deserialize_any(IntLeafVisitor)
        } else {
            deserializer.deserialize_any(IntMapVisitor(self.0))
        }
    }
}

struct IntLeafVisitor;

impl<'de> Visitor<'de> for IntLeafVisitor {
    type Value = Option<i64>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(Some(v))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(i64::try_from(v).ok())
    }

    fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_bool<E>(self, _v: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_str<E>(self, _v: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

struct IntMapVisitor<'a>(&'a [&'a str]);

impl<'de, 'a> Visitor<'de> for IntMapVisitor<'a> {
    type Value = Option<i64>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let target = self.0[0];
        let rest = &self.0[1..];
        let mut found = None;
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            if found.is_none() && key == target {
                found = map.next_value_seed(IntPathSeed(rest))?;
            } else {
                let _ = map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(found)
    }

    fn visit_bool<E>(self, _v: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E>(self, _v: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E>(self, _v: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E>(self, _v: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_str<E>(self, _v: &str) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_POST: &str = r#"{"did":"did:plc:yj3sjq3blzpynh27cumnp5ks","time_us":1732206349000167,"kind":"commit","commit":{"rev":"3lbhtytnn2k2f","operation":"create","collection":"app.bsky.feed.post","rkey":"3lbhtyteurk2y","record":{"$type":"app.bsky.feed.post","createdAt":"2024-11-21T16:09:27.095Z","langs":["en"],"reply":{"parent":{"cid":"bafy1","uri":"at://did:plc:parent/post/1"},"root":{"cid":"bafy2","uri":"at://did:plc:root/post/2"}},"text":"hello \"world\""},"cid":"bafy3"}}"#;
    const SAMPLE_IDENTITY: &str =
        r#"{"did":"did:plc:abc","time_us":1732206349000999,"kind":"identity","identity":{"did":"did:plc:abc","handle":"alice.bsky.social"}}"#;

    #[test]
    fn extracts_top_level_and_nested_strings() {
        assert_eq!(
            extract_json_str(SAMPLE_POST, &["did"]).as_deref(),
            Some("did:plc:yj3sjq3blzpynh27cumnp5ks")
        );
        assert_eq!(
            extract_json_str(SAMPLE_POST, &["kind"]).as_deref(),
            Some("commit")
        );
        assert_eq!(
            extract_json_str(SAMPLE_POST, &["commit", "operation"]).as_deref(),
            Some("create")
        );
        assert_eq!(
            extract_json_str(SAMPLE_POST, &["commit", "collection"]).as_deref(),
            Some("app.bsky.feed.post")
        );
        assert_eq!(
            extract_json_str(SAMPLE_POST, &["commit", "record", "text"]).as_deref(),
            Some("hello \"world\"")
        );
        assert_eq!(
            extract_json_str(
                SAMPLE_POST,
                &["commit", "record", "reply", "root", "uri"]
            )
            .as_deref(),
            Some("at://did:plc:root/post/2")
        );
    }

    #[test]
    fn returns_none_for_missing_or_wrong_type() {
        assert_eq!(
            extract_json_str(SAMPLE_IDENTITY, &["commit", "collection"]),
            None
        );
        assert_eq!(extract_json_str(SAMPLE_POST, &["time_us"]), None);
        assert_eq!(extract_json_str(SAMPLE_POST, &["commit"]), None);
        assert_eq!(extract_json_str(SAMPLE_POST, &["commit", "record", "langs"]), None);
        assert_eq!(extract_json_str("not valid json", &["did"]), None);
    }

    #[test]
    fn extracts_integers() {
        assert_eq!(
            extract_json_int(SAMPLE_POST, &["time_us"]),
            Some(1_732_206_349_000_167)
        );
        assert_eq!(
            extract_json_int(SAMPLE_IDENTITY, &["time_us"]),
            Some(1_732_206_349_000_999)
        );
        assert_eq!(extract_json_int(SAMPLE_POST, &["did"]), None);
        assert_eq!(extract_json_int(SAMPLE_POST, &["missing"]), None);
    }
}
