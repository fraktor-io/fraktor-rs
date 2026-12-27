// SPDX-License-Identifier: Apache-2.0
//! Whether a `.qnt` spec with `proof_part_of` may go without a replay of its own, because it proves
//! one part of a 1-step induction for a parent that is replayed (#3212). The rules are in Section
//! 4.3 of `docs/design/mbt-definition-and-gate.md`.

/// The value of a step limit in the registration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StepLimit {
  Absent,
  Integer(i64),
  /// Any other JSON value, `true` and `1.0` among them, or an integer outside the range of `i64`.
  NotInteger,
}

/// What `proof_part_of` holds, and what the repository has at that path.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParentPath {
  pub text:          bool,
  pub empty:         bool,
  pub absolute:      bool,
  /// The path has a `..` component.
  pub climbs:        bool,
  /// The path is spelled in its normal form.
  pub canonical:     bool,
  pub qnt:           bool,
  pub file:          bool,
  /// The path resolves to a place inside the repository.
  pub in_repository: bool,
  /// The path resolves to the spec that names it.
  pub own_spec:      bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParentVerdict {
  Accepted,
  /// `proof_part_of` is no string, or an empty one.
  NotText,
  /// The string is no normalized repository-relative `.qnt` path.
  NotNormalized,
  Missing,
  SelfReference,
}

/// One `mbt-replays` registration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Replay {
  pub of_parent:     bool,
  pub positive:      bool,
  pub quint_connect: bool,
  /// The registration keeps the schema, layer, file and negative-control rules.
  pub valid:         bool,
}

/// One file that the part imports, directly or through others.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Import {
  pub own_spec:  bool,
  /// The parent is this file, or imports it directly or through others.
  pub of_parent: bool,
  pub has_state: bool,
}

/// What the registration, the files and the registry say about one part.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProofPart {
  pub parent:               ParentPath,
  pub max_steps:            StepLimit,
  pub full_max_steps:       StepLimit,
  /// The part imports the parent directly.
  pub imports_parent:       bool,
  /// The imports that `brings_state` holds for.
  pub foreign_states:       usize,
  pub own_states:           usize,
  pub own_runs:             usize,
  /// The `quint-verify` entries of the parent.
  pub parent_registrations: usize,
  /// Those of them that declare `proof_part_of` themselves.
  pub parent_parts:         usize,
  /// The registrations that `replays_parent` holds for.
  pub parent_replays:       usize,
}

/// Every rule that the part breaks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Findings {
  pub parent:                ParentVerdict,
  pub max_steps:             bool,
  pub full_max_steps:        bool,
  pub parent_not_imported:   bool,
  pub foreign_state:         bool,
  pub own_state:             bool,
  pub own_run:               bool,
  pub parent_not_registered: bool,
  pub chained:               bool,
  pub parent_without_replay: bool,
}

/// Judges the value of `proof_part_of`.
pub fn judge_parent(path: ParentPath) -> ParentVerdict {
  if !path.text || path.empty {
    ParentVerdict::NotText
  } else if path.absolute || path.climbs || !path.canonical || !path.qnt {
    ParentVerdict::NotNormalized
  } else if !path.file || !path.in_repository {
    ParentVerdict::Missing
  } else if path.own_spec {
    ParentVerdict::SelfReference
  } else {
    ParentVerdict::Accepted
  }
}

/// The registration is the replay that a parent needs.
pub fn replays_parent(replay: Replay) -> bool {
  replay.of_parent && replay.positive && replay.quint_connect && replay.valid
}

/// The import gives the part state that is not the state of its parent.
pub fn brings_state(import: Import) -> bool {
  !import.own_spec && !import.of_parent && import.has_state
}

/// A part starts from any state that keeps the rules, so one step is all it may take.
fn one_step(limit: StepLimit, optional: bool) -> bool {
  match limit {
    | StepLimit::Absent => optional,
    | StepLimit::Integer(steps) => steps == 1,
    | StepLimit::NotInteger => false,
  }
}

/// Finds every broken rule. The rules about the parent are judged only for an accepted path.
pub fn judge(part: ProofPart) -> Findings {
  let parent = judge_parent(part.parent);
  let accepted = matches!(parent, ParentVerdict::Accepted);
  Findings {
    parent,
    max_steps: !one_step(part.max_steps, false),
    full_max_steps: !one_step(part.full_max_steps, true),
    parent_not_imported: accepted && !part.imports_parent,
    foreign_state: accepted && part.foreign_states > 0,
    own_state: part.own_states > 0,
    own_run: part.own_runs > 0,
    parent_not_registered: accepted && part.parent_registrations == 0,
    chained: accepted && part.parent_parts > 0,
    parent_without_replay: accepted && part.parent_replays == 0,
  }
}

/// The part needs no replay of its own.
pub fn exempt(findings: Findings) -> bool {
  matches!(findings.parent, ParentVerdict::Accepted)
    && !findings.max_steps
    && !findings.full_max_steps
    && !findings.parent_not_imported
    && !findings.foreign_state
    && !findings.own_state
    && !findings.own_run
    && !findings.parent_not_registered
    && !findings.chained
    && !findings.parent_without_replay
}
