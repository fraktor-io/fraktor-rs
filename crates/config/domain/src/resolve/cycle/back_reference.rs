// SPDX-License-Identifier: Apache-2.0

//! How a reference ends that leads back to something that is being resolved (#3668).

/// The end of a reference to a field that is being resolved, or to an object around such a field.
///
/// `a = {x = ${?b.x}}, b = {y = 1} ${?a}` reads `b` while `a.x` is being resolved, so `${?a}` leads back to where the
/// reading started. An optional reference on a cycle is missing, and a required one is an error
/// (`HOCON.md:714-717,849-853`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackReference {
  /// The reference does not lead back, and reads its target.
  Reads,
  /// The reference is missing.
  Missing,
  /// The resolve fails. An optional reference further out does not change that, since the required one has no value.
  Fails,
  /// The reference is the value of a field that is being resolved itself. Whoever reads that field closes the cycle.
  HandsOn,
}

impl BackReference {
  /// Decides the end of a reference to a whole value. `is_around` tells whether a field inside the target is being
  /// resolved. Looking back comes first (`HOCON.md:669-678`), so a reference that has lower layers to read
  /// (`looks_back`) does not lead back.
  #[must_use]
  pub const fn to_whole_value(is_optional: bool, is_around: bool, looks_back: bool) -> Self {
    if !is_around || looks_back {
      Self::Reads
    } else {
      Self::behind(is_optional, false)
    }
  }

  /// Decides the end of a reference behind which a lookup has met a value that is being resolved. `is_resolved_itself`
  /// tells whether the reference is the value of a field that is being resolved.
  #[must_use]
  pub const fn behind(is_optional: bool, is_resolved_itself: bool) -> Self {
    if is_optional {
      Self::Missing
    } else if is_resolved_itself {
      Self::HandsOn
    } else {
      Self::Fails
    }
  }

  /// Whether nothing takes back the failure of a required reference. A partial resolve (`keeps_unresolved`) reads the
  /// target once more after it, so a target that is being resolved itself (`is_target_active`) is left to an optional
  /// reference on the way.
  #[must_use]
  pub const fn stays_failed(keeps_unresolved: bool, is_target_active: bool) -> bool {
    !(keeps_unresolved && is_target_active)
  }
}
