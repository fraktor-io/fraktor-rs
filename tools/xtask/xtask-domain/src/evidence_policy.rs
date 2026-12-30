// SPDX-License-Identifier: Apache-2.0
//! Pure `#![no_std]` decision rules for Stage 1b evidence auditing and stage filtering (#821).
//!
//! Extracted to Lean 4 via Charon/Aeneas (`tools/lean/targets/EvidenceAudit.json`) and proved in
//! `tools/lean/tooling/EvidenceAudit.lean`. Production functions in `evidence.rs`, `audit.rs`, and
//! `selection.rs` delegate directly to these rules.

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum EventKind {
  PullRequest,
  MergeGroup,
  Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum StageKind {
  Draft,
  Ready,
  Group,
  Unknown,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SourceKind {
  Absent,
  Empty,
  DistinctFromBaseAndHead,
  CollidesWithBaseOrHead,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RouteKind {
  Docs,
  Tools,
  Product,
  Both,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IndependentKind {
  DocsHygiene,
  DocsWebsite,
  DocsSemantic,
  Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RequiredKind {
  BaseIdentity,
  DocsCheck,
  FastGates,
  ToolsGate,
  QuintShardsStep,
  QuintPrChecks,
  ProductOnly,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CheckScope {
  Independent,
  Primary,
  Unmapped,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ResolvedProvenance {
  pub run:     u64,
  pub attempt: u32,
}

/// What a job or a check run says about itself, compared with the `fast-gates` row it stands
/// beside. A job always states its run and attempt. A check run can lack either.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct CompanionFacts {
  /// It is `fast-gates-aislop`.
  pub named:       bool,
  pub succeeded:   bool,
  pub same_head:   bool,
  pub has_run:     bool,
  pub run:         u64,
  pub has_attempt: bool,
  pub attempt:     u32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct BindingFacts {
  pub equal:              bool,
  pub event:              EventKind,
  pub stage:              StageKind,
  pub run:                u64,
  pub attempt:            u32,
  pub base_distinct_head: bool,
  pub source:             SourceKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum RowVerdict {
  Accept,
  Unbound,
  Failed,
  Duplicate,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ExecutionHostVerdict {
  Ok,
  UnknownPlatform,
  MissingLinux,
  MissingMacos,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MergeGroupTestsVerdict {
  Ok,
  MalformedShard,
  MissingAll,
  MissingShard,
  /// Every shard that ran passed, but the job that compares them with the plan did not.
  MissingGate,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ItfMbtVerdict {
  Ok,
  MalformedShard,
  MissingAll,
  /// The first shard without a passed job.
  MissingShard(u8),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QuintShardsVerdict {
  Ok,
  InvalidMatrixParts,
  InvalidShardCount,
  IncompletePartShards,
}

pub fn classify_event(event: &str) -> EventKind {
  match event {
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | _ => EventKind::Unknown,
  }
}

pub fn classify_stage(stage: &str) -> StageKind {
  match stage {
    | "draft" => StageKind::Draft,
    | "ready" => StageKind::Ready,
    | "group" => StageKind::Group,
    | _ => StageKind::Unknown,
  }
}

pub fn classify_route(route: &str) -> RouteKind {
  match route {
    | "docs" => RouteKind::Docs,
    | "tools" => RouteKind::Tools,
    | "product" => RouteKind::Product,
    | _ => RouteKind::Both,
  }
}

pub fn classify_independent(name: &str) -> IndependentKind {
  match name {
    | "docs-ci/hygiene" => IndependentKind::DocsHygiene,
    | "docs-ci/website" => IndependentKind::DocsWebsite,
    | "docs-ci/semantic" => IndependentKind::DocsSemantic,
    | _ => IndependentKind::Other,
  }
}

pub fn classify_required(name: &str) -> RequiredKind {
  match name {
    | "trusted-base" | "candidate" => RequiredKind::BaseIdentity,
    | "docs-check" => RequiredKind::DocsCheck,
    | "fast-gates" => RequiredKind::FastGates,
    | "tools-locked" | "tools-quint" | "tools-cli-mbt" | "tools-negative" | "tools-lean" | "tools-axioms" => {
      RequiredKind::ToolsGate
    },
    | "quint-shards"
    | "quint-shards-accepts-any-split"
    | "quint-shards-accepts-unreceived-plan"
    | "quint-shards-leaves-out-when-all"
    | "quint-shards-publishes-without-every" => RequiredKind::QuintShardsStep,
    | "quint-pr-checks" => RequiredKind::QuintPrChecks,
    | _ => RequiredKind::ProductOnly,
  }
}

pub fn event_stage_valid(event: EventKind, stage: StageKind) -> bool {
  match event {
    | EventKind::PullRequest => matches!(stage, StageKind::Ready | StageKind::Draft),
    | EventKind::MergeGroup => matches!(stage, StageKind::Group),
    | EventKind::Unknown => false,
  }
}

pub fn is_bound(facts: BindingFacts) -> bool {
  if !facts.equal {
    return false;
  }
  if facts.run == 0 {
    return false;
  }
  if facts.attempt == 0 {
    return false;
  }
  if !facts.base_distinct_head {
    return false;
  }
  event_stage_valid(facts.event, facts.stage)
}

pub fn is_binding_valid(facts: BindingFacts) -> bool {
  if !is_bound(facts) {
    return false;
  }
  match facts.event {
    | EventKind::PullRequest => matches!(facts.source, SourceKind::DistinctFromBaseAndHead),
    | EventKind::MergeGroup => matches!(facts.source, SourceKind::Absent),
    | EventKind::Unknown => false,
  }
}

pub fn check_row(is_row_bound: bool, passed: bool, inserted: bool) -> RowVerdict {
  if !is_row_bound {
    return RowVerdict::Unbound;
  }
  if !passed {
    return RowVerdict::Failed;
  }
  if !inserted {
    return RowVerdict::Duplicate;
  }
  RowVerdict::Accept
}

pub fn check_execution_host(has_unknown: bool, has_linux: bool, has_macos: bool) -> ExecutionHostVerdict {
  if has_unknown {
    return ExecutionHostVerdict::UnknownPlatform;
  }
  if !has_linux {
    return ExecutionHostVerdict::MissingLinux;
  }
  if !has_macos {
    return ExecutionHostVerdict::MissingMacos;
  }
  ExecutionHostVerdict::Ok
}

/// The least number of shards that `MERGE_GROUP_TEST_SHARDS` allows for a run with shard `highest`.
fn merge_group_shard_count(highest: u8) -> u8 {
  if highest <= 2 {
    2
  } else if highest <= 4 {
    4
  } else if highest <= 8 {
    8
  } else {
    16
  }
}

/// `passed` is the number of shards that passed, and `highest` the highest of them.
pub fn check_merge_group_tests(has_unknown: bool, has_gate: bool, passed: u8, highest: u8) -> MergeGroupTestsVerdict {
  if has_unknown {
    return MergeGroupTestsVerdict::MalformedShard;
  }
  if passed == 0 {
    return MergeGroupTestsVerdict::MissingAll;
  }
  if passed != merge_group_shard_count(highest) {
    return MergeGroupTestsVerdict::MissingShard;
  }
  if !has_gate {
    return MergeGroupTestsVerdict::MissingGate;
  }
  MergeGroupTestsVerdict::Ok
}

/// The matrix of `itf-mbt` has four shards, and each argument tells whether that shard passed.
pub fn check_itf_mbt(
  has_unknown: bool,
  has_shard_1: bool,
  has_shard_2: bool,
  has_shard_3: bool,
  has_shard_4: bool,
) -> ItfMbtVerdict {
  if has_unknown {
    return ItfMbtVerdict::MalformedShard;
  }
  if !has_shard_1 && !has_shard_2 && !has_shard_3 && !has_shard_4 {
    return ItfMbtVerdict::MissingAll;
  }
  if !has_shard_1 {
    return ItfMbtVerdict::MissingShard(1);
  }
  if !has_shard_2 {
    return ItfMbtVerdict::MissingShard(2);
  }
  if !has_shard_3 {
    return ItfMbtVerdict::MissingShard(3);
  }
  if !has_shard_4 {
    return ItfMbtVerdict::MissingShard(4);
  }
  ItfMbtVerdict::Ok
}

pub fn shard_index_valid(index: u8, total: u8) -> bool {
  if total == 0 {
    return false;
  }
  if index == 0 {
    return false;
  }
  index <= total
}

pub fn part_shards_complete(declared_total: u8, unique_count: u8, all_in_range: bool) -> bool {
  if declared_total == 0 {
    return false;
  }
  if unique_count == declared_total {
    all_in_range
  } else {
    false
  }
}

/// Whether the shards of the live Quint matrix must be verified: a run that declares parts or shards
/// owes them, and a run that shows any live Quint job must declare it.
pub fn verifies_live_quint(declared_parts: u8, declared_shards: u8, ran: bool) -> bool {
  if declared_parts != 0 {
    return true;
  }
  if declared_shards != 0 {
    return true;
  }
  ran
}

pub fn check_quint_shards(
  expected_parts: u8,
  actual_parts: u8,
  expected_shards: u8,
  actual_shards: u8,
  all_parts_complete: bool,
) -> QuintShardsVerdict {
  if expected_parts == 0 {
    return QuintShardsVerdict::InvalidMatrixParts;
  }
  if actual_parts == expected_parts {
    if expected_shards == 0 {
      return QuintShardsVerdict::InvalidShardCount;
    }
    if actual_shards == expected_shards {
      if all_parts_complete {
        QuintShardsVerdict::Ok
      } else {
        QuintShardsVerdict::IncompletePartShards
      }
    } else {
      QuintShardsVerdict::InvalidShardCount
    }
  } else {
    QuintShardsVerdict::InvalidMatrixParts
  }
}

pub fn retain_independent(
  kind: IndependentKind,
  stage: StageKind,
  attempt: u32,
  website: bool,
  semantic: bool,
) -> bool {
  match kind {
    | IndependentKind::DocsHygiene => !(matches!(stage, StageKind::Draft) && attempt == 1),
    | IndependentKind::DocsWebsite => website,
    | IndependentKind::DocsSemantic => semantic,
    | IndependentKind::Other => true,
  }
}

pub fn retain_required(
  kind: RequiredKind,
  route: RouteKind,
  stage: StageKind,
  check_tools: bool,
  quint_pr_checks: bool,
) -> bool {
  match stage {
    | StageKind::Draft => {
      matches!(kind, RequiredKind::BaseIdentity | RequiredKind::DocsCheck | RequiredKind::FastGates)
    },
    | StageKind::Group => match route {
      | RouteKind::Docs => !matches!(kind, RequiredKind::QuintShardsStep | RequiredKind::QuintPrChecks),
      | RouteKind::Tools | RouteKind::Product | RouteKind::Both => {
        matches!(kind, RequiredKind::BaseIdentity | RequiredKind::FastGates | RequiredKind::ToolsGate)
      },
    },
    | StageKind::Ready | StageKind::Unknown => match kind {
      | RequiredKind::QuintShardsStep => check_tools,
      | RequiredKind::QuintPrChecks => quint_pr_checks,
      | RequiredKind::BaseIdentity
      | RequiredKind::DocsCheck
      | RequiredKind::FastGates
      | RequiredKind::ToolsGate
      | RequiredKind::ProductOnly => true,
    },
  }
}

pub fn resolve_check_provenance(
  scope: CheckScope,
  capture_run: u64,
  capture_attempt: u32,
  has_run: bool,
  check_run: u64,
  has_attempt: bool,
  check_attempt: u32,
) -> ResolvedProvenance {
  let run = if has_run { check_run } else { 0 };
  let attempt = if has_attempt { check_attempt } else { 0 };
  match scope {
    | CheckScope::Primary => ResolvedProvenance { run, attempt },
    | CheckScope::Independent | CheckScope::Unmapped => {
      if !has_run && !has_attempt {
        ResolvedProvenance { run: capture_run, attempt: capture_attempt }
      } else {
        ResolvedProvenance { run, attempt }
      }
    },
  }
}

pub fn adds_merge_group_pipeline(route: RouteKind, stage: StageKind) -> bool {
  match stage {
    | StageKind::Group => !matches!(route, RouteKind::Docs),
    | StageKind::Draft | StageKind::Ready | StageKind::Unknown => false,
  }
}

/// Whether a job or a check run is the other half of the `fast-gates` row of `gates_run` and
/// `gates_attempt`: a successful `fast-gates-aislop` of the same head, run and attempt.
pub fn is_fast_gates_companion(companion: CompanionFacts, gates_run: u64, gates_attempt: u32) -> bool {
  if !companion.named || !companion.succeeded || !companion.same_head {
    return false;
  }
  if !companion.has_run || !companion.has_attempt {
    return false;
  }
  companion.run == gates_run && companion.attempt == gates_attempt
}

/// Whether the `fast-gates` row passes: its own half passed, and a job or a check run is the other.
pub fn fast_gates_passed(gates_passed: bool, companion_job: bool, companion_check: bool) -> bool {
  gates_passed && (companion_job || companion_check)
}
