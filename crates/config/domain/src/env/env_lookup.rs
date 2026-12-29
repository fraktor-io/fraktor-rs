// SPDX-License-Identifier: Apache-2.0

//! Environment lookup policy for substitutions (HOCON.md:714-717,893-915,1534-1554).

/// What the resolver may do after a tree lookup misses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnvLookup {
  /// No variable can supply this reference.
  Blocked,
  /// The reference returns to an active enclosing field at this visit stack position.
  Cut(usize),
  /// Read a name and its descendants.
  Name,
  /// Probe indexed variables until the first gap.
  List,
}

impl EnvLookup {
  /// Chooses a lookup for a path. A dot inside a single key cannot be a path separator.
  /// Only a single key can have a list suffix.
  #[must_use]
  pub const fn for_path(depth: usize, literal_dot: bool, list_suffix: bool) -> Self {
    if literal_dot || depth == 0 {
      Self::Blocked
    } else if !list_suffix {
      Self::Name
    } else if depth == 1 {
      Self::List
    } else {
      Self::Blocked
    }
  }

  /// A reference on the visit stack encloses only its strict descendants.
  #[must_use]
  pub const fn encloses(field_depth: usize, depth: usize, prefix: bool, reference: bool) -> bool {
    reference && prefix && field_depth < depth
  }

  /// Whether a reference that looks back finds the definition that it stands in. `entered_again` says that its field was
  /// entered by a look back already. An append that is the only definition of its field reads nothing but itself, also
  /// where a copy of it is evaluated (`HOCON.md:684-689,738-746`).
  #[must_use]
  pub const fn closes_cycle(entered_again: bool, only_append: bool, own_field: bool) -> bool {
    entered_again || (only_append && own_field)
  }

  /// A look back can escape an enclosing reference, but cannot re-enter the same layer twice.
  /// `look_back` is absent for a final lookup and otherwise says whether it closes a cycle.
  #[must_use]
  pub const fn in_chain(self, look_back: Option<bool>, enclosing: Option<usize>) -> Self {
    match (look_back, enclosing) {
      | (Some(true), _) => Self::Blocked,
      | (None, Some(place)) => Self::Cut(place),
      | _ => self,
    }
  }

  /// Descendants hide the exact variable, including at intermediate object keys.
  #[must_use]
  pub const fn use_object(descendants: usize) -> bool {
    descendants != 0
  }

  /// Only a child removed before the first lookup of its path leaves that path unbound.
  #[must_use]
  pub const fn exposes_omission(depth: usize, already_read: bool) -> bool {
    depth > 1 && !already_read
  }
}
