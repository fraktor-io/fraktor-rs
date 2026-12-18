// SPDX-License-Identifier: Apache-2.0
/// Where the replay scanner encountered an expression.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub enum Context {
  Fixture,
  Quint,
  Argument,
}
