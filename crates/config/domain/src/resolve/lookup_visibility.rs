// SPDX-License-Identifier: Apache-2.0

//! Lookup and memo visibility in a stack of active merge layers (#1015).

/// The layers that affect a single path, accumulated from the outermost layer to the innermost.
///
/// A substitution can look back through a chain of substitutions, but entering an object starts a new
/// chain. Its children see the final values of other fields (`HOCON.md:669-694,790-825`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupVisibility {
  object_start: usize,
  below: Option<usize>,
  inside: Option<usize>,
  final_value: bool,
}

impl LookupVisibility {
  /// Starts a lookup. `object_start` is the stack depth on entry to the enclosing object, or zero at the root.
  #[must_use]
  pub const fn new(object_start: usize) -> Self {
    Self { object_start, below: None, inside: None, final_value: true }
  }

  /// Adds a layer at `place`. The prefix comparisons are inclusive, so both hold for the field itself.
  /// Only substitution and concatenation layers can look back.
  pub const fn observe(&mut self, place: usize, field_prefix: bool, path_prefix: bool, looks_back: bool) {
    if field_prefix {
      self.below = if looks_back && place >= self.object_start { Some(place) } else { None };
      if looks_back {
        self.final_value = false;
      }
    } else if path_prefix && looks_back {
      self.inside = Some(place);
    }
  }

  /// The innermost covering layer if its substitution must read the stack below it.
  #[must_use]
  pub const fn looks_back_from(self) -> Option<usize> {
    self.below
  }

  /// The innermost active substitution strictly inside the requested object.
  #[must_use]
  pub const fn active_layer_inside(self) -> Option<usize> {
    self.inside
  }

  /// Whether an entry being evaluated in a merge layer can reuse a memoized final value.
  /// A lower definition must stay distinct even when its own children look forward.
  #[must_use]
  pub const fn reads_final_value(self) -> bool {
    self.final_value
  }
}
