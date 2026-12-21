// SPDX-License-Identifier: Apache-2.0
use alloc::{
  collections::{BTreeMap, BTreeSet},
  fmt,
  string::{String, ToString},
  vec::Vec,
};

use crate::selection::Plan;

pub const EXECUTION_HOST_PLATFORMS: [&str; 2] = ["ubuntu-latest", "macos-15-intel"];
pub const EXECUTION_HOST_OBLIGATION: &str = "heavy/execution-host-link-check";
pub const EXECUTION_HOST_PREFIX: &str = "heavy/execution-host-link-check:";
pub const MERGE_GROUP_PREFLIGHT_OBLIGATION: &str = "merge-group-preflight";
pub const MERGE_GROUP_TESTS_SHARDS: [&str; 2] = ["1", "2"];
pub const MERGE_GROUP_TESTS_OBLIGATION: &str = "merge-group-tests";
pub const MERGE_GROUP_TESTS_PREFIX: &str = "merge-group-tests:";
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

pub fn bound(a: RunBinding<'_>, b: RunBinding<'_>) -> bool {
  a == b
    && a.run != 0
    && a.attempt != 0
    && a.base != a.head
    && matches!((a.event, a.stage), ("pull_request", "ready" | "draft") | ("merge_group", "group"))
}

pub fn binding_valid(b: RunBinding<'_>) -> bool {
  if !bound(b, b) {
    return false;
  }
  match b.event {
    | "pull_request" => b.source.is_some_and(|s| !s.is_empty() && s != b.base && s != b.head),
    | "merge_group" => b.source.is_none(),
    | _ => false,
  }
}

fn parse_shard_row(rest: &str) -> Option<(&str, u8, u8)> {
  let (part, frac) = rest.split_once(':')?;
  if part.is_empty() || part.contains(':') {
    return None;
  }
  let (index, total) = frac.split_once('/')?;
  let k: u8 = index.parse().ok()?;
  let n: u8 = total.parse().ok()?;
  (n > 0 && k >= 1 && k <= n).then_some((part, k, n))
}

fn verify_execution_host(seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  for ob in seen {
    if let Some(platform) = ob.strip_prefix(EXECUTION_HOST_PREFIX) {
      if !EXECUTION_HOST_PLATFORMS.contains(&platform) {
        return Err(VerifyError::UnknownExecutionHostPlatform(platform.to_string()));
      }
    }
  }
  for platform in EXECUTION_HOST_PLATFORMS {
    let mut full = String::from(EXECUTION_HOST_PREFIX);
    full.push_str(platform);
    if !seen.contains(full.as_str()) {
      return Err(VerifyError::MissingExecutionHostPlatform(platform));
    }
  }
  Ok(())
}

fn verify_merge_group_tests(seen: &BTreeSet<&str>) -> Result<(), VerifyError> {
  for ob in seen {
    if let Some(shard) = ob.strip_prefix(MERGE_GROUP_TESTS_PREFIX) {
      if !MERGE_GROUP_TESTS_SHARDS.contains(&shard) {
        return Err(VerifyError::MalformedShard((*ob).to_string()));
      }
    }
  }
  let mut missing = Vec::new();
  for shard in MERGE_GROUP_TESTS_SHARDS {
    let mut full = String::from(MERGE_GROUP_TESTS_PREFIX);
    full.push_str(shard);
    if !seen.contains(full.as_str()) {
      missing.push(full);
    }
  }
  if missing.len() == MERGE_GROUP_TESTS_SHARDS.len() {
    return Err(VerifyError::MissingObligation(MERGE_GROUP_TESTS_OBLIGATION.to_string()));
  }
  if let Some(first) = missing.into_iter().next() {
    return Err(VerifyError::MissingObligation(first));
  }
  Ok(())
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
  if expected.parts == 0 || actual_parts != expected.parts {
    return Err(VerifyError::InvalidMatrixParts { expected: expected.parts, actual: actual_parts });
  }
  if expected.shards == 0 || total_shards != expected.shards {
    return Err(VerifyError::InvalidShardCount { expected: expected.shards, actual: total_shards });
  }
  for (part, (n, indices)) in parts {
    if indices.len() != usize::from(n) || !(1..=n).all(|i| indices.contains(&i)) {
      return Err(VerifyError::IncompletePartShards(part.to_string()));
    }
  }
  Ok(())
}

pub fn verified(plan: &Plan, expected: RunBinding<'_>, rows: &[Row<'_>]) -> Result<(), VerifyError> {
  if !binding_valid(expected) {
    return Err(VerifyError::InvalidBinding);
  }
  let mut seen = BTreeSet::new();
  for row in rows {
    if !bound(expected, row.binding) {
      return Err(VerifyError::UnboundRow(row.obligation.to_string()));
    }
    if !row.passed {
      return Err(VerifyError::FailedObligation(row.obligation.to_string()));
    }
    if !seen.insert(row.obligation) {
      return Err(VerifyError::DuplicateObligation(row.obligation.to_string()));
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
    if !seen.contains(req) {
      return Err(VerifyError::MissingObligation((*req).to_string()));
    }
  }
  if plan.required.contains(&"quint-end") {
    verify_quint_shards(expected, &seen)?;
  }
  Ok(())
}
