// SPDX-License-Identifier: Apache-2.0
use std::error::Error;

use serde_core::de::{
  Deserialize, DeserializeOwned, Deserializer, EnumAccess, IgnoredAny, MapAccess, SeqAccess, VariantAccess, Visitor,
};
use signal_policy_domain::signal_allowed;

#[cfg(test)]
#[path = "lib_test.rs"]
mod tests;

/// Read one workflow YAML document with YAML 1.2 scalars.
///
/// Only YAML 1.2 booleans are booleans, `<<` stays a literal key, integers with
/// leading zeros stay strings, and `.inf`/`.nan` reach the visitor as floats.
pub fn parse<T: DeserializeOwned>(yaml: &[u8]) -> Result<T, Box<dyn Error>> {
  let options = serde_saphyr::options! {
    strict_booleans: true,
    merge_keys: serde_saphyr::MergeKeyPolicy::AsOrdinary,
    leading_zero_numbers_as_strings: true,
    non_finite_float_policy: serde_saphyr::NonFiniteFloatPolicy::PassThrough,
  };
  Ok(serde_saphyr::from_slice_with_options(yaml, options)?)
}

/// Validate workflow-level concurrency for named signals and review events.
pub fn validate(stem: &str, yaml: &[u8]) -> Result<(), Box<dyn Error>> {
  let doc: Node = parse(yaml)?;
  let named = stem.starts_with("pr-") && stem.ends_with("-signal");
  let review = |event: &str| matches!(event, "pull_request_review" | "pull_request_review_comment");
  let triggered = match doc.get("on") {
    | Some(Node::String(event)) => review(event),
    | Some(Node::Sequence(events)) => events.iter().filter_map(Node::as_str).any(review),
    | Some(Node::Mapping(events)) => events.iter().filter_map(|(key, _)| key.as_str()).any(review),
    | _ => false,
  };
  let concurrency = doc.get("concurrency");
  let expected = format!("{stem}-${{{{ github.event.pull_request.number }}}}-${{{{ github.run_id }}}}");
  let isolated = concurrency.and_then(|node| node.get("group")).and_then(Node::as_str) == Some(expected.as_str());
  let cancel = concurrency.and_then(|node| node.get("cancel-in-progress")).and_then(Node::as_bool);
  if !signal_allowed(named, triggered, cancel != Some(false), isolated) {
    return Err(format!("require cancel-in-progress: false and group: {expected}").into());
  }
  Ok(())
}

/// The parts of a YAML node the policy reads; every other scalar is `Other`.
enum Node {
  String(String),
  Bool(bool),
  Sequence(Vec<Node>),
  Mapping(Vec<(Node, Node)>),
  Other,
}

impl Node {
  fn get(&self, key: &str) -> Option<&Node> {
    match self {
      | Node::Mapping(entries) => entries.iter().find(|(name, _)| name.as_str() == Some(key)).map(|(_, value)| value),
      | _ => None,
    }
  }

  fn as_str(&self) -> Option<&str> {
    match self {
      | Node::String(text) => Some(text),
      | _ => None,
    }
  }

  fn as_bool(&self) -> Option<bool> {
    match self {
      | Node::Bool(flag) => Some(*flag),
      | _ => None,
    }
  }
}

impl<'de> Deserialize<'de> for Node {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_any(NodeVisitor)
  }
}

struct NodeVisitor;

impl<'de> Visitor<'de> for NodeVisitor {
  type Value = Node;

  fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
    formatter.write_str("a YAML node")
  }

  fn visit_bool<E>(self, flag: bool) -> Result<Node, E> {
    Ok(Node::Bool(flag))
  }

  fn visit_i64<E>(self, _: i64) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_u64<E>(self, _: u64) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_i128<E>(self, _: i128) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_u128<E>(self, _: u128) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_f64<E>(self, _: f64) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_str<E>(self, text: &str) -> Result<Node, E> {
    Ok(Node::String(text.to_owned()))
  }

  fn visit_bytes<E>(self, _: &[u8]) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_unit<E>(self) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_none<E>(self) -> Result<Node, E> {
    Ok(Node::Other)
  }

  fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Node, D::Error> {
    Node::deserialize(deserializer)
  }

  fn visit_newtype_struct<D: Deserializer<'de>>(self, deserializer: D) -> Result<Node, D::Error> {
    Node::deserialize(deserializer)
  }

  fn visit_seq<A: SeqAccess<'de>>(self, mut items: A) -> Result<Node, A::Error> {
    let mut nodes = Vec::new();
    while let Some(node) = items.next_element()? {
      nodes.push(node);
    }
    Ok(Node::Sequence(nodes))
  }

  fn visit_map<A: MapAccess<'de>>(self, mut entries: A) -> Result<Node, A::Error> {
    let mut nodes = Vec::new();
    while let Some(entry) = entries.next_entry()? {
      nodes.push(entry);
    }
    Ok(Node::Mapping(nodes))
  }

  fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<Node, A::Error> {
    let (IgnoredAny, variant) = data.variant()?;
    variant.newtype_variant()
  }
}
