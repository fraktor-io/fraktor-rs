// SPDX-License-Identifier: Apache-2.0

//! Result of joining two adjacent values per `HOCON.md` "Value concatenation".

use crate::concat::ConcatKind;

/// How two adjacent values on one line combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConcatDecision {
  /// Both values are simple: join their text and the whitespace between them into a string.
  JoinStrings,
  /// Both values are lists, or one is a list and the other converts to one: append the right elements to the left list.
  AppendLists,
  /// Both values are objects: merge them, with the right object overriding the left.
  MergeObjects,
  /// The kinds differ, which is an error.
  Reject,
}

impl ConcatDecision {
  /// Decides how `left` and the value to its right combine.
  pub fn decide(left: ConcatKind, right: ConcatKind) -> Self {
    match left {
      | ConcatKind::Simple => match right {
        | ConcatKind::Simple => Self::JoinStrings,
        | _ => Self::Reject,
      },
      | ConcatKind::List => match right {
        | ConcatKind::List | ConcatKind::IndexedObject => Self::AppendLists,
        | _ => Self::Reject,
      },
      | ConcatKind::Object => match right {
        | ConcatKind::Object | ConcatKind::IndexedObject => Self::MergeObjects,
        | _ => Self::Reject,
      },
      | ConcatKind::IndexedObject => match right {
        | ConcatKind::Object | ConcatKind::IndexedObject => Self::MergeObjects,
        | ConcatKind::List => Self::AppendLists,
        | ConcatKind::Simple => Self::Reject,
      },
    }
  }

  /// Returns `true` when the whitespace between the two values is part of the result.
  pub fn keeps_whitespace(self) -> bool {
    matches!(self, Self::JoinStrings)
  }
}
