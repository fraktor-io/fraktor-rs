// SPDX-License-Identifier: Apache-2.0
#![no_std]

extern crate alloc;

mod attempt;
pub use attempt::Attempt;
mod commit_sha;
pub use commit_sha::CommitSha;
mod event_kind;
pub use event_kind::EventKind;
mod phase;
pub use phase::Phase;
mod notification;
pub use notification::Notification;
mod status;
pub use status::Status;
mod evidence_verdict;
pub use evidence_verdict::EvidenceVerdict;
mod obligation;
pub use obligation::Obligation;
mod lane_assignment;
pub use lane_assignment::LaneAssignment;
mod platform;
pub use platform::Platform;
mod presence;
pub use presence::Presence;
mod inventory_comparison;
pub use inventory_comparison::InventoryComparison;
mod evidence;
pub use evidence::{advance, bind, cache_write_allowed, evidence_verdict, Run};
mod plan;
pub use plan::CheckPlan;
mod release;
pub use release::{release, NextestReleaseAsset};

/// A name alone is ambiguous across packages and test targets.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct TestIdentity<T> {
  pub package: T,
  pub target: T,
  pub kind: T,
  pub name: T,
}

/// Compare each identity in the union, including occurrences excluded by a filter.
pub fn inventory_parity(cargo: Presence, nextest: Presence) -> InventoryComparison {
  match (cargo, nextest) {
    | (Presence::Duplicate, _) | (_, Presence::Duplicate) => InventoryComparison::Duplicate,
    | (Presence::Filtered, _) | (_, Presence::Filtered) => InventoryComparison::Filtered,
    | (Presence::Selected, Presence::Selected)
    | (Presence::Ignored, Presence::Ignored)
    | (Presence::Absent, Presence::Absent) => InventoryComparison::Equal,
    | (Presence::Absent, _) => InventoryComparison::Extra,
    | (_, Presence::Absent) => InventoryComparison::Missing,
    | _ => InventoryComparison::IgnoredMismatch,
  }
}

pub mod lean_kernel_targets;
pub mod lean_layout;
pub mod lean_omega;
pub mod lean_targets;
pub mod matrix_plan;
pub mod merge_group_gate;
pub mod merge_group_split;
pub mod replay_control;
pub mod replay_shards;
pub mod bench_report;
pub mod pekko_differences;
pub mod pekko_spec_coverage;
pub mod pekko_spec_decisions;
pub mod proof_part;
pub mod qnt_coverage;
pub mod license_origin;
pub mod typed_actor_context_tests;
