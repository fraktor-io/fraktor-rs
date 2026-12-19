// SPDX-License-Identifier: Apache-2.0
//! The decisions of `xtask spec-kind` (docs/design/spec-kind.md): which kind a
//! replay proves, whether it earns the declared kind, and whether a spec declares one.
#![no_std]
mod kind;
pub use kind::Kind;
mod declared;
pub use declared::Declared;
mod host;
pub use host::Host;
mod package;
pub use package::Package;
mod surface;
pub use surface::Surface;
mod verdict;
pub use verdict::Verdict;
mod remedy;
pub use remedy::Remedy;
mod mode;
pub use mode::Mode;

/// A library crate under `crates/` is public API; a tool or the examples is not.
pub fn package_surface(class: Package) -> Surface {
  match class {
    | Package::Library => Surface::Public,
    | Package::Other => Surface::Internal,
  }
}

/// A replay is public when every package it names is, and internal as soon as one is not.
pub fn replay_surface(items: &[Surface]) -> Surface {
  let mut seen = Surface::Public;
  let mut i = 0;
  while i < items.len() {
    seen = match items[i] {
      | Surface::Internal => Surface::Internal,
      | Surface::Public => seen,
    };
    i += 1;
  }
  seen
}

/// Only an external replay through public API proves `interface`. A replay is allowed exactly
/// when the spec claims `interface` if and only if the replay proves it: an `interface` spec
/// with any other replay overstates its kind, and a `boundary` or `impl` spec with such a replay
/// understates it. An in-crate replay is reported as such even when it also names a tool.
pub fn replay_verdict(claim: Kind, place: Host, exposure: Surface) -> Verdict {
  match (claim, place, exposure) {
    | (Kind::Interface, Host::InCrate, _) => Verdict::InterfaceReplayInCrate,
    | (Kind::Interface, Host::External, Surface::Internal) => Verdict::InterfaceReplayOffSurface,
    | (Kind::Interface, Host::External, Surface::Public) => Verdict::Allowed,
    | (Kind::Boundary | Kind::Impl, Host::External, Surface::Public) => Verdict::KindUnderstated,
    | (Kind::Boundary | Kind::Impl, _, _) => Verdict::Allowed,
  }
}

/// Every spec declares its kind.
pub fn header_verdict(file: Declared) -> Verdict {
  match file {
    | Declared::Kind(_) => Verdict::Allowed,
    | Declared::Undeclared => Verdict::KindUndeclared,
  }
}

/// Whether a run that read every input passes: with no finding, or in `Warn` mode.
pub fn run_passes(mode: Mode, clean: bool) -> bool {
  match mode {
    | Mode::Check => clean,
    | Mode::Warn => true,
  }
}

/// One remediation per rejection, none for `Allowed`.
pub fn hint(outcome: Verdict) -> Option<Remedy> {
  match outcome {
    | Verdict::Allowed => None,
    | Verdict::InterfaceReplayInCrate => Some(Remedy::MoveReplayOutOfCrate),
    | Verdict::InterfaceReplayOffSurface => Some(Remedy::ReplayThroughLibraries),
    | Verdict::KindUndeclared => Some(Remedy::DeclareKind),
    | Verdict::KindUnderstated => Some(Remedy::DeclareInterface),
  }
}
