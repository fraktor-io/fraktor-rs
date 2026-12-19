// SPDX-License-Identifier: Apache-2.0
//! A positive replay must name a negative control for the same specification.

/// The first broken condition on a link, in registry diagnostic order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ControlLink {
  /// The list is missing, malformed or empty.
  Missing,
  /// The referenced registration does not exist.
  Unknown,
  /// The registration is not a negative control.
  WrongRole,
  /// The control targets another specification.
  DifferentSpec,
  /// The control is a negative replay of the same specification.
  Valid,
}

/// Classify one reference or the absence of a required reference.
pub fn classify(listed: bool, found: bool, negative: bool, same_spec: bool) -> ControlLink {
  if !listed {
    ControlLink::Missing
  } else if !found {
    ControlLink::Unknown
  } else if !negative {
    ControlLink::WrongRole
  } else if !same_spec {
    ControlLink::DifferentSpec
  } else {
    ControlLink::Valid
  }
}
