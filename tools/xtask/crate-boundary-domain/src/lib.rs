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
/// through an optional normal dependency on an entry crate.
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
    | (PackageFamily::Integrator, DependencyFamily::ConfigEntry) => match kind {
      | DependencyKind::Normal if optional => Verdict::Allowed,
      | _ => Verdict::FacadeNotOptional,
    },
    | (_, DependencyFamily::ConfigEntry | DependencyFamily::ConfigInner) => Verdict::ReachesConfig,
    | (_, _) => Verdict::Allowed,
  }
}
