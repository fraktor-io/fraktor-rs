// SPDX-License-Identifier: Apache-2.0

//! Decision about where the result of an evaluation may be retained (#1015).

/// Place where a resolved result is retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoScope {
  /// The result holds for the whole document.
  Document,
  /// The result holds only for lookups under the same restrictions.
  Restricted,
  /// The result left out a link to an evaluation that is still active, and waits for its end.
  Pending,
  /// The result is not retained.
  Discard,
}

impl MemoScope {
  /// Decides about the result of the active evaluation at index `own`.
  ///
  /// `head` is the lowest active evaluation that a broken cycle inside the result led back to.
  /// `restricted` tells that some field shows only its earlier definitions. A pending result without
  /// a value is dropped, because the missing link belongs to the cycle and not to the definition.
  pub fn decide(restricted: bool, head: Option<usize>, own: usize, has_value: bool) -> Self {
    let waits = match head {
      | Some(index) => index < own,
      | None => false,
    };
    if waits {
      return if has_value { Self::Pending } else { Self::Discard };
    }
    if restricted {
      Self::Restricted
    } else {
      Self::Document
    }
  }
}
