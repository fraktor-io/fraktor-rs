// SPDX-License-Identifier: Apache-2.0

//! Whether an omission stands once its field is evaluated (#3128).

/// The lowest place of the visit stack at which an optional reference met a cycle and read its target as omitted.
///
/// The target of such a reference is still being evaluated. What a field above it was given for the reference
/// holds only inside that evaluation (`HOCON.md:714-716`), so an omission there is not the value of the field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CycleCut {
  lowest: Option<usize>,
}

impl CycleCut {
  /// No reference met a cycle.
  #[must_use]
  pub const fn new() -> Self {
    Self { lowest: None }
  }

  /// Records that a reference read the field at `place` of the visit stack as omitted.
  pub const fn cut(&mut self, place: usize) {
    self.lowest = match self.lowest {
      | Some(lowest) if lowest <= place => Some(lowest),
      | _ => Some(place),
    };
  }

  /// Records a lookup that looked back in the field at `place` of the visit stack, or in no field that is still being
  /// evaluated. When nothing stood below, the field has no value for this lookup only: once it is evaluated, its
  /// upper layers count as well (`HOCON.md:714-716,839-853`). This also holds when the lookup goes on somewhere else.
  pub const fn look_back(&mut self, place: Option<usize>, is_found: bool) {
    if let (Some(place), false) = (place, is_found) {
      self.cut(place);
    }
  }

  /// The mark of two parts of one evaluation together.
  #[must_use]
  pub const fn join(self, other: Self) -> Self {
    let mut joined = self;
    if let Some(place) = other.lowest {
      joined.cut(place);
    }
    joined
  }

  /// Ends the visit of the field at `place`, the top of the visit stack. Returns whether an omission of it is
  /// final: no field below it that is still being evaluated was read as omitted.
  pub const fn end_visit(&mut self, place: usize) -> bool {
    match self.lowest {
      | Some(lowest) if lowest < place => false,
      | _ => {
        self.lowest = None;
        true
      },
    }
  }
}

impl Default for CycleCut {
  fn default() -> Self {
    Self::new()
  }
}
