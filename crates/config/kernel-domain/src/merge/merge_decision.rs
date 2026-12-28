// SPDX-License-Identifier: Apache-2.0

//! Decision table for HOCON `with_fallback` merging (#1011).

use crate::merge::ValueKind;

/// Outcome of merging a receiver (`winner`) value with a `fallback` value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MergeDecision {
  /// Neither side defines the key.
  KeepAbsent,
  /// The receiver wins and hides the fallback without changing its openness.
  KeepWinner,
  /// The receiver object hides a non-object fallback and ignores any later fallbacks.
  CloseWinner,
  /// The receiver is absent, so the fallback supplies the value.
  TakeFallback,
  /// Both sides are objects (with an open receiver) and merge recursively.
  MergeObjects,
  /// At least one side is unresolved (and not hidden), so merging waits until resolution.
  DelayMerge,
}

impl MergeDecision {
  /// Decides how `winner` merges with `fallback` per `HOCON.md` "Config object merging and file
  /// merging".
  pub fn decide(winner: ValueKind, fallback: ValueKind) -> Self {
    match winner {
      | ValueKind::Absent => match fallback {
        | ValueKind::Absent => Self::KeepAbsent,
        | _ => Self::TakeFallback,
      },
      | ValueKind::Scalar | ValueKind::List | ValueKind::ClosedObject => Self::KeepWinner,
      | ValueKind::Object => match fallback {
        | ValueKind::Absent => Self::KeepWinner,
        | ValueKind::Scalar | ValueKind::List => Self::CloseWinner,
        | ValueKind::Object | ValueKind::ClosedObject => Self::MergeObjects,
        | ValueKind::Unresolved => Self::DelayMerge,
      },
      | ValueKind::Unresolved => match fallback {
        | ValueKind::Absent => Self::KeepWinner,
        | _ => Self::DelayMerge,
      },
    }
  }

  /// Returns the [`ValueKind`] produced when applying this decision to `winner` and `fallback`.
  pub fn result_kind(self, winner: ValueKind, fallback: ValueKind) -> ValueKind {
    match self {
      | Self::KeepAbsent => ValueKind::Absent,
      | Self::KeepWinner => winner,
      | Self::CloseWinner => ValueKind::ClosedObject,
      | Self::TakeFallback => fallback,
      | Self::MergeObjects => match fallback {
        | ValueKind::ClosedObject => ValueKind::ClosedObject,
        | _ => ValueKind::Object,
      },
      | Self::DelayMerge => ValueKind::Unresolved,
    }
  }
}
