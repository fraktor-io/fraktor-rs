// SPDX-License-Identifier: Apache-2.0
//! The cached ITF traces of each spec, with the traces of mutants set apart.

use std::{collections::BTreeMap, fs, path::Path};

use serde::Deserialize;
use serde_json::{Map, Value};

const MANIFEST: &str = "itf-cache/manifest.json";

#[derive(Deserialize)]
struct Manifest {
  entries: BTreeMap<String, Entry>,
}

#[derive(Deserialize)]
struct Entry {
  spec:  String,
  trace: String,
  main:  Option<String>,
  init:  Option<String>,
  step:  Option<String>,
  test:  Option<String>,
}

impl Entry {
  fn is_mutant(&self, id: &str) -> bool {
    let id = id.split_once('/').map_or(id, |(_, rest)| rest);
    let names = [&self.main, &self.init, &self.step, &self.test];
    is_mutant_name(id) || names.into_iter().flatten().any(|name| is_mutant_name(name))
  }
}

/// The trace files of one spec. One file may hold several traces.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct SpecTraces {
  pub(super) positive:     Vec<String>,
  pub(super) mutant_count: usize,
}

/// One state of a trace, by variable name.
pub(super) type State = Map<String, Value>;

/// A cached file: one trace, or a bundle of traces. An untagged enum would buffer the whole file.
#[derive(Deserialize)]
struct Document {
  states: Option<Vec<State>>,
  traces: Option<Vec<Trace>>,
}

#[derive(Deserialize)]
struct Trace {
  states: Vec<State>,
}

/// The trace files that the manifest names, by spec.
pub(super) fn read_manifest(root: &Path) -> Result<BTreeMap<String, SpecTraces>, String> {
  let text = fs::read_to_string(root.join(MANIFEST)).map_err(|e| format!("cannot read `{MANIFEST}`: {e}"))?;
  let manifest: Manifest = serde_json::from_str(&text).map_err(|e| format!("cannot parse `{MANIFEST}`: {e}"))?;
  let mut specs: BTreeMap<String, SpecTraces> = BTreeMap::new();
  for (id, entry) in manifest.entries {
    let mutant = entry.is_mutant(&id);
    let traces = specs.entry(entry.spec).or_default();
    if mutant {
      traces.mutant_count += 1;
    } else {
      traces.positive.push(entry.trace);
    }
  }
  Ok(specs)
}

/// Every state of every trace in one cached file.
pub(super) fn read_states(root: &Path, trace: &str) -> Result<Vec<State>, String> {
  let bytes = fs::read(root.join(trace)).map_err(|e| format!("cannot read `{trace}`: {e}"))?;
  let document: Document = serde_json::from_slice(&bytes).map_err(|e| format!("cannot parse `{trace}`: {e}"))?;
  let bundled = document.traces.into_iter().flatten().map(|trace| trace.states);
  let states: Vec<State> = document.states.into_iter().chain(bundled).flatten().collect();
  if states.is_empty() {
    return Err(format!("`{trace}` holds no state"));
  }
  Ok(states)
}

/// Whether a name has `bug`, `mutant` or `broken` as a whole word of its camel or snake case.
///
/// The manifest has no field for mutants, so the names are all there is. `Debug` is one word and
/// does not match. A mutant without such a word, as `initForgetsToWakeUp`, is taken for a correct
/// trace.
pub(super) fn is_mutant_name(name: &str) -> bool {
  let mut words = vec![String::new()];
  let mut after_lower = false;
  for c in name.chars() {
    if !c.is_ascii_alphanumeric() || (c.is_ascii_uppercase() && after_lower) {
      words.push(String::new());
    }
    if c.is_ascii_alphanumeric() {
      words.last_mut().into_iter().for_each(|word| word.push(c.to_ascii_lowercase()));
    }
    after_lower = c.is_ascii_lowercase() || c.is_ascii_digit();
  }
  words.iter().any(|word| matches!(word.as_str(), "bug" | "mutant" | "broken"))
}
