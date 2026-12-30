// SPDX-License-Identifier: Apache-2.0
//! `mbt-trace-evidence` (#1982): verifies that every expected `mode: "quint-connect"`
//! registration under `mbt-replays/*.json` produced at least one real runtime Quint
//! trace record (`exit_code == 0` and `steps >= 1`) captured by `quint-shim`.
mod evidence_record;
mod replay_entry;
mod shard_filter;
mod verify_options;

use std::{
  collections::{BTreeMap, BTreeSet},
  path::Path,
};

use evidence_record::{load_evidence, EvidenceRecord};
use replay_entry::{load_quint_connect_entries, ReplayEntry};
use shard_filter::{filter_by_shard, require_other_owners, ShardSpec};
use verify_options::{parse_options, VerifyOptions};

/// Runs the `mbt-trace-evidence` subcommand.
pub fn execute(args: &[String]) -> Result<(), String> {
  let options = parse_options(args)?;
  let summary = verify(&options)?;
  println!("{summary}");
  Ok(())
}

fn verify(options: &VerifyOptions) -> Result<String, String> {
  let mut expected = load_quint_connect_entries(&options.root, options.job.as_deref())?;
  if expected.is_empty() {
    return Err("no matching `mode: \"quint-connect\"` registrations found to verify".into());
  }
  if let Some(shard) = options.shard {
    let owned =
      filter_by_shard(&expected, shard, options.lists.as_deref(), options.job.as_deref(), &options.unit_owners)?;
    if owned.is_empty() {
      return verify_without_suite(options, shard, &expected);
    }
    expected = owned;
  }
  let records = load_evidence(&options.evidence)?;
  let coverage = build_coverage(&records);
  let ambiguous_basenames = find_ambiguous_basenames(&expected);
  let mut missing = Vec::new();
  let mut covered_specs = BTreeSet::new();
  for entry in &expected {
    if is_entry_covered(entry, &coverage, &ambiguous_basenames) {
      covered_specs.insert(entry.spec.as_str());
    } else {
      missing.push(format!(
        "mbt-replays/{}.json: missing runtime trace evidence for spec `{}` (test `{}`)",
        entry.id, entry.spec, entry.test
      ));
    }
  }
  if !missing.is_empty() {
    for line in &missing {
      eprintln!("{line}");
    }
    return Err(format!(
      "{} registered quint-connect MBT test(s) lack runtime trace evidence in {}",
      missing.len(),
      options.evidence.display()
    ));
  }
  Ok(format!(
    "mbt-trace-evidence: ok ({} registration(s), {} unique spec(s), {} runtime record(s))",
    expected.len(),
    covered_specs.len(),
    records.len()
  ))
}

/// A shard that runs no registered replay passes only when its own plan gives each of them to
/// another shard. It needs no evidence, but evidence that is there must still be valid.
fn verify_without_suite(
  options: &VerifyOptions,
  shard: ShardSpec,
  registered: &[ReplayEntry],
) -> Result<String, String> {
  require_other_owners(registered, shard, options.lists.as_deref(), options.job.as_deref())?;
  let written =
    options.evidence.try_exists().map_err(|err| format!("read evidence {}: {err}", options.evidence.display()))?;
  let records = if written { load_evidence(&options.evidence)?.len() } else { 0 };
  Ok(format!(
    "mbt-trace-evidence: ok (0 registration(s), 0 unique spec(s), {records} runtime record(s)); shard {shard} has no \
     suite, and other shards run all {} registration(s)",
    registered.len()
  ))
}

struct Coverage {
  exact_tests_by_spec:         BTreeMap<String, BTreeSet<String>>,
  temp_tests_by_spec_basename: BTreeMap<String, BTreeSet<String>>,
}

fn build_coverage(records: &[EvidenceRecord]) -> Coverage {
  let mut exact_tests_by_spec: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  let mut temp_tests_by_spec_basename: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
  for record in records {
    if is_outside_repo_path(&record.spec) {
      if let Some(name) = Path::new(&record.spec).file_name().and_then(|s| s.to_str()) {
        temp_tests_by_spec_basename.entry(name.to_owned()).or_default().insert(record.test.clone());
      }
    } else {
      exact_tests_by_spec.entry(record.spec.clone()).or_default().insert(record.test.clone());
    }
  }
  Coverage { exact_tests_by_spec, temp_tests_by_spec_basename }
}

fn is_outside_repo_path(spec: &str) -> bool {
  spec.starts_with('/')
    || (spec.len() >= 3
      && spec.as_bytes()[0].is_ascii_alphabetic()
      && spec.as_bytes()[1] == b':'
      && spec.as_bytes()[2] == b'/')
}

fn find_ambiguous_basenames(entries: &[ReplayEntry]) -> BTreeSet<String> {
  let mut by_basename: BTreeMap<String, BTreeSet<&str>> = BTreeMap::new();
  for entry in entries {
    if let Some(name) = Path::new(&entry.spec).file_name().and_then(|s| s.to_str()) {
      by_basename.entry(name.to_owned()).or_default().insert(entry.spec.as_str());
    }
  }
  by_basename.into_iter().filter(|(_, specs)| specs.len() > 1).map(|(name, _)| name).collect()
}

fn is_entry_covered(entry: &ReplayEntry, coverage: &Coverage, ambiguous_basenames: &BTreeSet<String>) -> bool {
  if coverage.exact_tests_by_spec.get(&entry.spec).is_some_and(|tests| tests.contains(&entry.test)) {
    return true;
  }
  let Some(name) = Path::new(&entry.spec).file_name().and_then(|s| s.to_str()) else {
    return false;
  };
  !ambiguous_basenames.contains(name)
    && coverage.temp_tests_by_spec_basename.get(name).is_some_and(|tests| tests.contains(&entry.test))
}
