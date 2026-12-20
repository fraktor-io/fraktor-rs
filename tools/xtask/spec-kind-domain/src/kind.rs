// SPDX-License-Identifier: Apache-2.0
/// What a Quint spec states, from the strongest claim to the weakest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Kind {
  /// A contract of the public API, port traits included.
  Interface,
  /// A contract of an internal module, a tool, or the examples.
  Boundary,
  /// A mechanism.
  Impl,
}
