// SPDX-License-Identifier: Apache-2.0

//! Lookup and memo visibility in a stack of active merge layers (#1015).

/// The layers that affect a single path, accumulated from the outermost layer to the innermost.
///
/// A substitution can look back through a chain of substitutions, which starts anew in an object and in a referenced
/// list (`ReferenceChain`). What is inside sees the final values of other fields (`HOCON.md:669-694,790-825`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupVisibility {
  chain_start: usize,
  below: Option<usize>,
  inside: Option<usize>,
  final_value: bool,
}

impl LookupVisibility {
  /// Starts a lookup. `chain_start` is the first place that the lookup may look back from.
  #[must_use]
  pub const fn new(chain_start: usize) -> Self {
    Self { chain_start, below: None, inside: None, final_value: true }
  }

  /// Adds a layer at `place`. The prefix comparisons are inclusive, so both hold for the field itself.
  /// Only substitution and concatenation layers can look back.
  pub const fn observe(&mut self, place: usize, field_prefix: bool, path_prefix: bool, looks_back: bool) {
    if field_prefix {
      self.below = if looks_back && place >= self.chain_start { Some(place) } else { None };
      if looks_back {
        self.final_value = false;
      }
    } else if path_prefix && looks_back && place >= self.chain_start {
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

  /// Whether an entry takes the value that is remembered for its path. `is_final_reading` tells that the entry stands
  /// where every reader sees it, and `is_same_append` that the value was made of the very concatenation that stands in
  /// the entry. An append is evaluated once for all readers of its field. The value has its element already, and
  /// evaluating it here once more would add the element to that value (`HOCON.md:719-746`).
  #[must_use]
  pub const fn reuses_entry(self, is_final_reading: bool, is_same_append: bool) -> bool {
    is_final_reading || is_same_append || self.reads_final_value()
  }
}
