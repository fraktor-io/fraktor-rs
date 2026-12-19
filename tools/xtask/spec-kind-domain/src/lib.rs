// SPDX-License-Identifier: Apache-2.0
//! The decisions of `xtask spec-kind` (docs/design/spec-kind.md): which kind a
//! replay proves, whether it earns the declared kind, whether a spec declares one, and whether
//! the `impl` spec of a contract pair observes state of its own.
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
mod support;
pub use support::Support;
mod seen;
pub use seen::Seen;
mod link;
pub use link::Link;

/// A library crate under `crates/` is public API; a tool or the examples is not. A test-support
/// crate does not count: the replay is judged by the library crates it drives.
pub fn package_surface(class: Package) -> Surface {
  match class {
    | Package::Library | Package::TestSupport => Surface::Public,
    | Package::Other => Surface::Internal,
  }
}

/// A replay is judged by the library crates it drives: one whose packages are all public but that
/// names no library crate, only test-support crates, proves nothing public.
pub fn driven_surface(surface: Surface, drives_a_library: bool) -> Surface {
  match (surface, drives_a_library) {
    | (Surface::Public, true) => Surface::Public,
    | _ => Surface::Internal,
  }
}

/// A test-support declaration holds when the crate is unpublished, a dev-dependency only, and free
/// of library crates.
pub fn support_verdict(facts: Support) -> Verdict {
  if facts.unpublished && facts.dev_only && facts.no_product_dependency {
    Verdict::Allowed
  } else {
    Verdict::TestSupportMisdeclared
  }
}

/// The class of a package outside `crates/`: a test-support crate only when it declares the role
/// and the declaration holds, any other package otherwise.
pub fn support_class(declared: Option<Support>) -> Package {
  match declared {
    | Some(facts) => match support_verdict(facts) {
      | Verdict::Allowed => Package::TestSupport,
      | _ => Package::Other,
    },
    | None => Package::Other,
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

/// One dimension of a contract pair (state variables, the variables the invariant reads, or the
/// fields the positive replay compares), one item per variable of the `impl` side. The pair is
/// distinguished in it when the `impl` side has a variable of its own; shared ones, such as the
/// state a rollback restores, are allowed alongside.
pub fn pair_verdict(items: &[Seen]) -> Verdict {
  let mut outcome = Verdict::PairUndistinguished;
  let mut i = 0;
  while i < items.len() {
    outcome = match items[i] {
      | Seen::Own => Verdict::Allowed,
      | Seen::Shared => outcome,
    };
    i += 1;
  }
  outcome
}

/// The variables the invariant of a pair's contract reads, one item per variable: `Shared` when
/// the `impl` spec has a state variable of that name. The contract's invariant states what a user
/// observes, so it reads none of them, `on` included.
pub fn contract_invariant_verdict(items: &[Seen]) -> Verdict {
  let mut outcome = Verdict::Allowed;
  let mut i = 0;
  while i < items.len() {
    outcome = match items[i] {
      | Seen::Shared => Verdict::ContractInvariantReadsImpl,
      | Seen::Own => outcome,
    };
    i += 1;
  }
  outcome
}

/// The variables the invariant of a pair's contract reads, one item per variable: `Own` when it
/// is a state variable of the contract. An invariant that reads none of them constrains nothing.
pub fn contract_invariant_scope(items: &[Seen]) -> Verdict {
  let mut outcome = Verdict::ContractInvariantEmpty;
  let mut i = 0;
  while i < items.len() {
    outcome = match items[i] {
      | Seen::Own => Verdict::Allowed,
      | Seen::Shared => outcome,
    };
    i += 1;
  }
  outcome
}

/// A spec that declares a counterpart: both must name each other, and the pair is one `interface`
/// contract and one `impl` mechanism.
pub fn pair_link_verdict(link: Link, this: Declared, other: Declared) -> Verdict {
  match (link, this, other) {
    | (Link::Dangling, _, _) => Verdict::PairDangling,
    | (Link::OneSided, _, _) => Verdict::PairOneSided,
    | (Link::Mutual, Declared::Kind(Kind::Interface), Declared::Kind(Kind::Impl))
    | (Link::Mutual, Declared::Kind(Kind::Impl), Declared::Kind(Kind::Interface)) => Verdict::Allowed,
    | (Link::Mutual, _, _) => Verdict::PairKinds,
  }
}

/// A `<stem>_contract.qnt` that is not part of a declared pair: undeclared when `<stem>.qnt` is
/// beside it, unmatched otherwise.
pub fn contract_name_verdict(declared: bool, mechanism_beside: bool) -> Verdict {
  match (declared, mechanism_beside) {
    | (true, _) => Verdict::Allowed,
    | (false, true) => Verdict::PairUndeclared,
    | (false, false) => Verdict::PairUnmatched,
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
    | Verdict::TestSupportMisdeclared => Some(Remedy::KeepTestSupportApart),
    | Verdict::PairUndistinguished => Some(Remedy::SeparateObservations),
    | Verdict::ContractInvariantReadsImpl => Some(Remedy::InvariantOverContractState),
    | Verdict::ContractInvariantEmpty => Some(Remedy::ConstrainContractState),
    | Verdict::PairOneSided | Verdict::PairUndeclared => Some(Remedy::DeclarePairBothWays),
    | Verdict::PairDangling | Verdict::PairUnmatched => Some(Remedy::NameAnExistingCounterpart),
    | Verdict::PairKinds => Some(Remedy::PairInterfaceWithImpl),
  }
}
