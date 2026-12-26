// SPDX-License-Identifier: Apache-2.0
/// The decision on one dependency edge.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  Allowed,
  /// A config crate depends on a workspace crate outside the family.
  LeavesFamily,
  /// A config crate depends on a crate from outside the workspace.
  ExternalCrate,
  /// A package that is neither a facade nor a config crate depends on config
  /// outside the approved exception, or a facade depends on a config crate
  /// other than the two entry crates.
  ReachesConfig,
  /// A facade depends on an entry crate without an optional normal dependency.
  FacadeNotOptional,
}
