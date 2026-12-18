// SPDX-License-Identifier: Apache-2.0
/// The side of the config boundary a workspace package sits on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PackageFamily {
  /// `fraktor-config` or a `fraktor-config-*` crate.
  Config,
  /// One of the five Fraktor facade crates, which may opt into config.
  Integrator,
  /// Every other package, Fraktor kernels, domains, and ports included.
  Other,
}
