// SPDX-License-Identifier: Apache-2.0
use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec::Vec,
};

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum Kind {
  Read,
  Generate,
  Register,
}

pub type Edges = BTreeSet<(String, Kind, String)>;

pub fn resolve(reader: &str, value: &str) -> Option<String> {
  if value.is_empty() || value.starts_with('/') || value.contains('\\') {
    return None;
  }
  let mut parts: Vec<_> = reader.split('/').collect();
  parts.pop();
  for p in value.split('/') {
    match p {
      | "" | "." => (),
      | ".." => {
        parts.pop()?;
      },
      | _ => parts.push(p),
    }
  }
  Some(parts.join("/"))
}

pub fn registrations(name: &str, spec: &str, edges: &mut Edges) {
  edges.insert((spec.into(), Kind::Register, name.into()));
  edges.insert((name.into(), Kind::Register, spec.into()));
}

fn expand<'a>(paths: &[&'a str], files: &'a BTreeMap<String, String>) -> Option<Vec<&'a str>> {
  let mut found = Vec::new();
  for path in paths {
    if let Some((prefix, suffix)) = path.split_once('*') {
      if !prefix.ends_with('/') || !matches!(suffix, "" | ".rs") {
        return None;
      }
      let n = found.len();
      found.extend(files.keys().filter(|p| p.starts_with(prefix) && p.ends_with(suffix)).map(String::as_str));
      if found.len() == n {
        return None;
      }
    } else {
      found.push(*path);
    }
  }
  (!found.is_empty()).then_some(found)
}

pub fn generated(
  name: &str,
  inputs: &[&str],
  outputs: &[&str],
  files: &BTreeMap<String, String>,
  edges: &mut Edges,
) -> Option<()> {
  let outputs = expand(outputs, files)?;
  for input in expand(inputs, files)? {
    if input != name {
      registrations(name, input, edges);
    }
    for &output in &outputs {
      edges.insert((input.into(), Kind::Generate, output.into()));
    }
  }
  Some(())
}
