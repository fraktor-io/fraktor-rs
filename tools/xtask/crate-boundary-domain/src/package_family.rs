// SPDX-License-Identifier: Apache-2.0
/// The side of the config boundary a workspace package sits on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PackageFamily {
  /// `fraktor-config` or a `fraktor-config-*` crate.
  Config,
  /// One of the five Fraktor facade crates, which may opt into config.
  Integrator,
  /// `fraktor-remote-kernel`, the one kernel with an approved exception (2026-12-27, #3101).
  RemoteKernel,
  /// Every other package, the other Fraktor kernels, domains, and ports included.
  Other,
}
