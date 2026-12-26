// SPDX-License-Identifier: Apache-2.0
//! The config crate-family boundary of `docs/design/config-hocon-architecture.md` section 2.2.
#![no_std]
mod verdict;
pub use verdict::Verdict;
mod dependency_family;
pub use dependency_family::DependencyFamily;
mod dependency_kind;
pub use dependency_kind::DependencyKind;
mod package_family;
pub use package_family::PackageFamily;

/// Decide one dependency edge. Config crates stay inside their family in every
/// dependency kind; outside it, only a facade may reach config, and only
/// through an optional normal dependency on an entry crate. The one approved
/// exception (2026-12-27, #3101) is the normal dependency of
/// `fraktor-remote-kernel` on `fraktor-config-kernel`, which reads the `Config`
/// values that arrive in messages (Pekko `MiscMessageSerializer.scala:553-556`).
pub fn boundary_verdict(
  package: PackageFamily,
  dependency: DependencyFamily,
  kind: DependencyKind,
  optional: bool,
) -> Verdict {
  match (package, dependency) {
    | (PackageFamily::Config, DependencyFamily::Fraktor) => Verdict::LeavesFamily,
    | (PackageFamily::Config, DependencyFamily::External) => Verdict::ExternalCrate,
    | (PackageFamily::Config, _) => Verdict::Allowed,
    | (PackageFamily::Integrator, DependencyFamily::ConfigKernel | DependencyFamily::ConfigFacade) => match kind {
      | DependencyKind::Normal if optional => Verdict::Allowed,
      | _ => Verdict::FacadeNotOptional,
    },
    | (PackageFamily::RemoteKernel, DependencyFamily::ConfigKernel) => match kind {
      | DependencyKind::Normal => Verdict::Allowed,
      | _ => Verdict::ReachesConfig,
    },
    | (_, DependencyFamily::ConfigKernel | DependencyFamily::ConfigFacade | DependencyFamily::ConfigInner) => {
      Verdict::ReachesConfig
    },
    | (_, _) => Verdict::Allowed,
  }
}
