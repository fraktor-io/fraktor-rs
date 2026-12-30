// SPDX-License-Identifier: Apache-2.0
use alloc::{
  collections::{BTreeMap, BTreeSet},
  fmt, format,
  string::{String, ToString},
};

use crate::{
  evidence_policy::{
    check_execution_host, check_itf_mbt, check_merge_group_tests, check_quint_shards, check_row, classify_event,
    classify_stage, is_binding_valid, is_bound, part_shards_complete, shard_index_valid, verifies_live_quint,
    BindingFacts, ExecutionHostVerdict, ItfMbtVerdict, MergeGroupTestsVerdict, QuintShardsVerdict, RowVerdict,
    SourceKind,
  },
  selection::Plan,
};

pub const EXECUTION_HOST_PLATFORMS: [&str; 2] = ["ubuntu-latest", "macos-15-intel"];
pub const EXECUTION_HOST_OBLIGATION: &str = "heavy/execution-host-link-check";
pub const EXECUTION_HOST_PREFIX: &str = "heavy/execution-host-link-check:";
pub const MERGE_GROUP_PREFLIGHT_OBLIGATION: &str = "merge-group-preflight";
/// The shards of each job that a matrix splits in two. A row names one as `<obligation>:<shard>`.
pub const TWO_SHARDS: [&str; 2] = ["1", "2"];
pub const ITF_MBT_OBLIGATION: &str = "itf-mbt";
/// The shards of `itf-mbt`. A row names one as `itf-mbt:<shard>`.
pub const ITF_MBT_SHARDS: [&str; 4] = ["1", "2", "3", "4"];
pub const MERGE_GROUP_TESTS_OBLIGATION: &str = "merge-group-tests";
pub const MERGE_GROUP_TESTS_GATE_OBLIGATION: &str = "merge-group-tests-gate";
/// Every shard that `MERGE_GROUP_TEST_SHARDS` can give.
pub const MERGE_GROUP_TESTS_SHARDS: [&str; 16] =
  ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"];
pub const QUINT_SHARD_PREFIX: &str = "quint-shard:";

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RunBinding<'a> {
  pub event:   &'a str,
  pub base:    &'a str,
  pub head:    &'a str,
  pub source:  Option<&'a str>,
  pub parts:   u8,
  pub shards:  u8,
  pub run:     u64,
  pub attempt: u32,
  pub stage:   &'a str,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Row<'a> {
  pub obligation: &'a str,
  pub binding:    RunBinding<'a>,
  pub passed:     bool,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum VerifyError {
  InvalidBinding,
  UnboundRow(String),
  FailedObligation(String),
  DuplicateObligation(String),
  MissingObligation(String),
  MissingExecutionHostPlatform(&'static str),
  UnknownExecutionHostPlatform(String),
  InvalidMatrixParts { expected: u8, actual: u8 },
  InvalidShardCount { expected: u8, actual: u8 },
  IncompletePartShards(String),
  MalformedShard(String),
}

impl VerifyError {
  pub fn code(&self) -> &'static str {
    match self {
      | Self::InvalidBinding => "invalid-binding",
      | Self::UnboundRow(_) => "unbound-row",
      | Self::FailedObligation(_) => "failed-obligation",
      | Self::DuplicateObligation(_) => "duplicate-obligation",
      | Self::MissingObligation(_) => "missing-obligation",
      | Self::MissingExecutionHostPlatform(_) => "missing-execution-host-platform",
      | Self::UnknownExecutionHostPlatform(_) => "unknown-execution-host-platform",
      | Self::InvalidMatrixParts { .. } => "invalid-matrix-parts",
      | Self::InvalidShardCount { .. } => "invalid-shard-count",
      | Self::IncompletePartShards(_) => "incomplete-part-shards",
      | Self::MalformedShard(_) => "malformed-shard",
    }
  }
}

impl fmt::Display for VerifyError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidBinding => f.write_str("invalid-binding"),
      | Self::UnboundRow(ob) => write!(f, "unbound-row: {ob}"),
      | Self::FailedObligation(ob) => write!(f, "failed-obligation: {ob}"),
      | Self::DuplicateObligation(ob) => write!(f, "duplicate-obligation: {ob}"),
      | Self::MissingObligation(ob) => write!(f, "missing-obligation: {ob}"),
      | Self::MissingExecutionHostPlatform(p) => write!(f, "missing-execution-host-platform: {p}"),
      | Self::UnknownExecutionHostPlatform(p) => write!(f, "unknown-execution-host-platform: {p}"),
      | Self::InvalidMatrixParts { expected, actual } => {
        write!(f, "invalid-matrix-parts: expected={expected} actual={actual}")
      },
      | Self::InvalidShardCount { expected, actual } => {
        write!(f, "invalid-shard-count: expected={expected} actual={actual}")
      },
      | Self::IncompletePartShards(part) => write!(f, "incomplete-part-shards: {part}"),
      | Self::MalformedShard(raw) => write!(f, "malformed-shard: {raw}"),
    }
  }
}

fn classify_source(b: RunBinding<'_>) -> SourceKind {
  match b.source {
    | None => SourceKind::Absent,
    | Some("") => SourceKind::Empty,
    | Some(s) if s != b.base && s != b.head => SourceKind::DistinctFromBaseAndHead,
    | Some(_) => SourceKind::CollidesWithBaseOrHead,
  }
}

fn binding_facts(a: RunBinding<'_>, b: RunBinding<'_>) -> BindingFacts {
  BindingFacts {
    equal:              a == b,
    event:              classify_event(a.event),
    stage:              classify_stage(a.stage),
    run:                a.run,
    attempt:            a.attempt,
    base_distinct_head: a.base != a.head,
    source:             classify_source(a),
  }
}

pub fn bound(a: RunBinding<'_>, b: RunBinding<'_>) -> bool {
  is_bound(binding_facts(a, b))
}

pub fn binding_valid(b: RunBinding<'_>) -> bool {
  is_binding_valid(binding_facts(b, b))
}

fn parse_shard_row(rest: &str) -> Option<(&str, u8, u8)> {
  let (part, frac) = rest.split_once(':')?;
  if part.is_empty() || part.contains(':') {
    return None;
  }
  let (index, total) = frac.split_once('/')?;
  let k: u8 = index.parse().ok()?;
  let n: u8 = total.parse().ok()?;
  shard_index_valid(k, n).then_some((part, k, n))
}

fn verify_execution_host(seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  let mut unknown: Option<&str> = None;
  for ob in seen {
    if let Some(platform) = ob.strip_prefix(EXECUTION_HOST_PREFIX) {
      if !EXECUTION_HOST_PLATFORMS.contains(&platform) {
        unknown = Some(platform);
        break;
      }
    }
  }
  let has_linux = seen.contains("heavy/execution-host-link-check:ubuntu-latest");
  let has_macos = seen.contains("heavy/execution-host-link-check:macos-15-intel");
  match check_execution_host(unknown.is_some(), has_linux, has_macos) {
    | ExecutionHostVerdict::Ok => Ok(()),
    | ExecutionHostVerdict::UnknownPlatform => {
      Err(VerifyError::UnknownExecutionHostPlatform(unknown.unwrap_or_default().to_string()))
    },
    | ExecutionHostVerdict::MissingLinux => Err(VerifyError::MissingExecutionHostPlatform(EXECUTION_HOST_PLATFORMS[0])),
    | ExecutionHostVerdict::MissingMacos => Err(VerifyError::MissingExecutionHostPlatform(EXECUTION_HOST_PLATFORMS[1])),
  }
}

/// A shard of `obligation` that `known` does not name, and whether each known one passed.
fn shards_of<'a, const N: usize>(
  obligation: &str,
  known: [&str; N],
  seen: &BTreeSet<&'a str>,
) -> (Option<&'a str>, [bool; N]) {
  let shards = || seen.iter().filter_map(|ob| ob.strip_prefix(obligation)?.strip_prefix(':'));
  (shards().find(|shard| !known.contains(shard)), known.map(|shard| shards().any(|seen| seen == shard)))
}

/// Every shard of `merge-group-tests` must have passed, and the job behind them that knows how many
/// there are.
fn verify_merge_group_tests(seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  let obligation = MERGE_GROUP_TESTS_OBLIGATION;
  let (unknown, shards) = shards_of(obligation, MERGE_GROUP_TESTS_SHARDS, seen);
  let row = |shard: &str| format!("{obligation}:{shard}");
  let passed = shards.iter().filter(|passed| **passed).count() as u8;
  let highest = shards.iter().rposition(|passed| *passed).map_or(0, |at| at as u8 + 1);
  match check_merge_group_tests(unknown.is_some(), seen.contains(MERGE_GROUP_TESTS_GATE_OBLIGATION), passed, highest) {
    | MergeGroupTestsVerdict::Ok => Ok(()),
    | MergeGroupTestsVerdict::MalformedShard => Err(VerifyError::MalformedShard(row(unknown.unwrap_or_default()))),
    | MergeGroupTestsVerdict::MissingAll => Err(VerifyError::MissingObligation(obligation.to_string())),
    | MergeGroupTestsVerdict::MissingShard => {
      let first = shards.iter().position(|passed| !passed).map_or("", |at| MERGE_GROUP_TESTS_SHARDS[at]);
      Err(VerifyError::MissingObligation(row(first)))
    },
    | MergeGroupTestsVerdict::MissingGate => {
      Err(VerifyError::MissingObligation(MERGE_GROUP_TESTS_GATE_OBLIGATION.to_string()))
    },
  }
}

/// All four shards of `itf-mbt` must have passed.
fn verify_itf_mbt(seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  let obligation = ITF_MBT_OBLIGATION;
  let (unknown, [first, second, third, fourth]) = shards_of(obligation, ITF_MBT_SHARDS, seen);
  match check_itf_mbt(unknown.is_some(), first, second, third, fourth) {
    | ItfMbtVerdict::Ok => Ok(()),
    | ItfMbtVerdict::MalformedShard => {
      Err(VerifyError::MalformedShard(format!("{obligation}:{}", unknown.unwrap_or_default())))
    },
    | ItfMbtVerdict::MissingAll => Err(VerifyError::MissingObligation(obligation.to_string())),
    | ItfMbtVerdict::MissingShard(shard) => Err(VerifyError::MissingObligation(format!("{obligation}:{shard}"))),
  }
}

fn verify_quint_shards(expected: RunBinding<'_>, seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  let mut parts: BTreeMap<&str, (u8, BTreeSet<u8>)> = BTreeMap::new();
  let mut total_shards: u8 = 0;
  for ob in seen {
    let Some(rest) = ob.strip_prefix(QUINT_SHARD_PREFIX) else {
      continue;
    };
    let Some((part, k, n)) = parse_shard_row(rest) else {
      return Err(VerifyError::MalformedShard(rest.to_string()));
    };
    total_shards = total_shards.saturating_add(1);
    let entry = parts.entry(part).or_insert_with(|| (n, BTreeSet::new()));
    if entry.0 != n {
      return Err(VerifyError::IncompletePartShards(part.to_string()));
    }
    entry.1.insert(k);
  }
  let actual_parts = u8::try_from(parts.len()).unwrap_or(u8::MAX);
  let incomplete_part = parts.into_iter().find_map(|(part, (n, indices))| {
    let unique_count = u8::try_from(indices.len()).unwrap_or(u8::MAX);
    let all_in_range = (1..=n).all(|i| indices.contains(&i));
    (!part_shards_complete(n, unique_count, all_in_range)).then_some(part)
  });
  match check_quint_shards(expected.parts, actual_parts, expected.shards, total_shards, incomplete_part.is_none()) {
    | QuintShardsVerdict::Ok => Ok(()),
    | QuintShardsVerdict::InvalidMatrixParts => {
      Err(VerifyError::InvalidMatrixParts { expected: expected.parts, actual: actual_parts })
    },
    | QuintShardsVerdict::InvalidShardCount => {
      Err(VerifyError::InvalidShardCount { expected: expected.shards, actual: total_shards })
    },
    | QuintShardsVerdict::IncompletePartShards => {
      Err(VerifyError::IncompletePartShards(incomplete_part.unwrap_or_default().to_string()))
    },
  }
}

pub fn verified(plan: &Plan, expected: RunBinding<'_>, rows: &[Row<'_>]) -> Result<(), VerifyError> {
  if !binding_valid(expected) {
    return Err(VerifyError::InvalidBinding);
  }
  let mut seen = BTreeSet::new();
  for row in rows {
    let is_row_bound = bound(expected, row.binding);
    let inserted = if is_row_bound && row.passed { seen.insert(row.obligation) } else { false };
    match check_row(is_row_bound, row.passed, inserted) {
      | RowVerdict::Accept => {},
      | RowVerdict::Unbound => return Err(VerifyError::UnboundRow(row.obligation.to_string())),
      | RowVerdict::Failed => return Err(VerifyError::FailedObligation(row.obligation.to_string())),
      | RowVerdict::Duplicate => return Err(VerifyError::DuplicateObligation(row.obligation.to_string())),
    }
  }
  for req in plan.required.iter().chain(&plan.independent) {
    if *req == EXECUTION_HOST_OBLIGATION {
      verify_execution_host(&seen)?;
      continue;
    }
    if *req == MERGE_GROUP_TESTS_OBLIGATION {
      verify_merge_group_tests(&seen)?;
      continue;
    }
    if *req == ITF_MBT_OBLIGATION {
      verify_itf_mbt(&seen)?;
      continue;
    }
    if !seen.contains(req) {
      return Err(VerifyError::MissingObligation((*req).to_string()));
    }
  }
  let live_quint_ran = seen.iter().any(|ob| *ob == "quint-end" || ob.starts_with(QUINT_SHARD_PREFIX));
  if verifies_live_quint(expected.parts, expected.shards, live_quint_ran) {
    verify_quint_shards(expected, &seen)?;
  }
  Ok(())
}
