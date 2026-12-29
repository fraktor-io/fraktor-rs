// SPDX-License-Identifier: Apache-2.0
//! The boundaries of two crate families, config (`docs/design/config-hocon-architecture.md`
//! section 2.2) and cluster (`docs/design/cluster-port-plan.md` section 2), and the layout of every
//! crate below `crates/` ([`crate_layout`]) and the [`maturity`] of its group.
#![no_std]
extern crate alloc;
pub mod crate_layout;
pub mod maturity;
mod verdict;
pub use verdict::Verdict;
mod dependency_family;
pub use dependency_family::DependencyFamily;
mod dependency_kind;
pub use dependency_kind::DependencyKind;
mod package_family;
pub use package_family::PackageFamily;
mod cluster_crate;
pub use cluster_crate::ClusterCrate;
mod cluster_name;
pub use cluster_name::ClusterName;
mod cluster_source;
pub use cluster_source::ClusterSource;
mod cluster_target;
pub use cluster_target::ClusterTarget;
mod cluster_verdict;
pub use cluster_verdict::ClusterVerdict;
mod cluster_family;
pub use cluster_family::{edge_verdict, source_of};

/// Decide one dependency edge. Config crates stay inside their family in every
/// dependency kind; outside it, only a facade may reach config, and only
/// through an optional normal dependency on an entry crate. Two exceptions are
/// approved, both for a normal dependency on `fraktor-config-kernel`:
///
/// - `fraktor-remote-kernel` (2026-12-27, #3101) reads the `Config` values that
///   arrive in messages (Pekko `MiscMessageSerializer.scala:553-556`).
/// - `fraktor-cluster-kernel` (2026-12-27, #884) sends, parses and compares the
///   `Config` of a joining node (Pekko `ClusterMessageSerializer.scala:265-281`,
///   `JoinConfigCompatChecker.scala:40,78-98`).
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
    | (PackageFamily::RemoteKernel | PackageFamily::ClusterKernel, DependencyFamily::ConfigKernel) => match kind {
      | DependencyKind::Normal => Verdict::Allowed,
      | _ => Verdict::ReachesConfig,
    },
    | (_, DependencyFamily::ConfigKernel | DependencyFamily::ConfigFacade | DependencyFamily::ConfigInner) => {
      Verdict::ReachesConfig
    },
    | (_, _) => Verdict::Allowed,
  }
}
