// SPDX-License-Identifier: Apache-2.0
/// The Cargo table a dependency is declared in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DependencyKind {
  Normal,
  Build,
  Dev,
}
