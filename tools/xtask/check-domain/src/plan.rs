// SPDX-License-Identifier: Apache-2.0
use crate::{LaneAssignment, Obligation};

pub struct CheckPlan;
impl CheckPlan {
  pub fn lane(step: Obligation) -> LaneAssignment {
    match step {
      | Obligation::Inventory
      | Obligation::Nextest
      | Obligation::Port
      | Obligation::Tracing
      | Obligation::Draft
      | Obligation::Workflow
      | Obligation::Shards
      | Obligation::SynTests
      | Obligation::Replays => LaneAssignment::Tests,
      | Obligation::Docs
      | Obligation::Clippy
      | Obligation::KernelClippy
      | Obligation::Fmt
      | Obligation::Thumb
      | Obligation::Blocking
      | Obligation::Wasm32
      | Obligation::Support
      | Obligation::Lock
      | Obligation::Dependencies
      | Obligation::Architecture
      | Obligation::Hosts
      | Obligation::Manifest
      | Obligation::Suppression
      | Obligation::BaseSyn
      | Obligation::Syn => LaneAssignment::Lints,
    }
  }
  pub const REQUIRED: [Obligation; 25] = [
    Obligation::Inventory,
    Obligation::Nextest,
    Obligation::Port,
    Obligation::Tracing,
    Obligation::Draft,
    Obligation::Workflow,
    Obligation::Shards,
    Obligation::SynTests,
    Obligation::Replays,
    Obligation::Docs,
    Obligation::Clippy,
    Obligation::KernelClippy,
    Obligation::Fmt,
    Obligation::Thumb,
    Obligation::Blocking,
    Obligation::Wasm32,
    Obligation::Support,
    Obligation::Lock,
    Obligation::Dependencies,
    Obligation::Architecture,
    Obligation::Hosts,
    Obligation::Manifest,
    Obligation::Suppression,
    Obligation::BaseSyn,
    Obligation::Syn,
  ];
  pub fn complete(lane: LaneAssignment, steps: &[Obligation]) -> bool {
    let mut required = Self::REQUIRED.iter().filter(|s| Self::lane(**s) == lane);
    required.clone().count() == steps.len() && required.all(|s| steps.contains(s))
  }
}
