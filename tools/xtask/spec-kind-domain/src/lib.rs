// SPDX-License-Identifier: Apache-2.0
//! The decisions of `xtask spec-kind` (docs/design/spec-kind.md): whether a spec declares a kind,
//! what its replays and its text say against that kind, and whether the list lets it pass.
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
mod sign;
pub use sign::Sign;
mod weight;
pub use weight::Weight;
mod row;
pub use row::Row;
mod base;
pub use base::Base;
mod row_verdict;
pub use row_verdict::RowVerdict;
pub mod caution;
pub mod layout;
pub mod proof_part;
pub mod version;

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

/// Only an external replay through public API proves `interface`, so an `interface` spec admits
/// no other replay. A `boundary` or `impl` spec admits every replay. An in-crate replay is
/// reported as such even when it also names a tool.
pub fn replay_verdict(claim: Kind, place: Host, exposure: Surface) -> Verdict {
  match (claim, place, exposure) {
    | (Kind::Interface, Host::InCrate, _) => Verdict::InterfaceReplayInCrate,
    | (Kind::Interface, Host::External, Surface::Internal) => Verdict::InterfaceReplayOffSurface,
    | (Kind::Interface, Host::External, Surface::Public) => Verdict::Allowed,
    | (Kind::Boundary | Kind::Impl, _, _) => Verdict::Allowed,
  }
}

/// Every spec declares its kind.
pub fn header_verdict(file: Declared) -> Verdict {
  match file {
    | Declared::Kind(_) => Verdict::Allowed,
    | Declared::Undeclared => Verdict::KindUndeclared,
    | Declared::Unreadable => Verdict::KindUnreadable,
  }
}

/// A missing contract counts against an internal spec only, every other sign against an
/// `interface` spec only.
pub fn sign_verdict(claim: Kind, seen: Sign) -> Verdict {
  match (claim, seen) {
    | (Kind::Interface, Sign::HiddenItem) => Verdict::HiddenItem,
    | (Kind::Interface, Sign::StateNotSeen) => Verdict::StateNotSeen,
    | (Kind::Interface, Sign::NoPekkoLines) => Verdict::NoPekkoLines,
    | (Kind::Interface, Sign::Caution) => Verdict::CautionNotApproved,
    | (Kind::Boundary, Sign::NoContract) => Verdict::NoContractForm,
    | (Kind::Impl, Sign::NoContract) => Verdict::NoContractAbove,
    | (Kind::Interface, Sign::NoContract) => Verdict::Allowed,
    | (Kind::Boundary | Kind::Impl, Sign::HiddenItem | Sign::StateNotSeen | Sign::NoPekkoLines | Sign::Caution) => {
      Verdict::Allowed
    },
  }
}

/// One remediation per rejection, none for `Allowed`.
pub fn hint(outcome: Verdict) -> Option<Remedy> {
  match outcome {
    | Verdict::Allowed => None,
    | Verdict::InterfaceReplayInCrate => Some(Remedy::MoveReplayOutOfCrate),
    | Verdict::InterfaceReplayOffSurface => Some(Remedy::ReplayThroughLibraries),
    | Verdict::HiddenItem => Some(Remedy::ReplayWithoutHiddenItems),
    | Verdict::NoContractForm => Some(Remedy::StateContract),
    | Verdict::NoContractAbove => Some(Remedy::KeepContract),
    | Verdict::StateNotSeen => Some(Remedy::SplitInternals),
    | Verdict::NoPekkoLines => Some(Remedy::CitePekko),
    | Verdict::CautionNotApproved => Some(Remedy::AskOwner),
    | Verdict::KindUndeclared | Verdict::KindUnreadable => Some(Remedy::DeclareKind),
  }
}

pub fn finding_weight(finding: Verdict) -> Weight {
  match finding {
    | Verdict::Allowed => Weight::Free,
    | Verdict::StateNotSeen | Verdict::NoPekkoLines => Weight::Hint,
    | Verdict::InterfaceReplayInCrate
    | Verdict::InterfaceReplayOffSurface
    | Verdict::HiddenItem
    | Verdict::NoContractForm
    | Verdict::NoContractAbove => Weight::Certain,
    | Verdict::CautionNotApproved | Verdict::KindUndeclared | Verdict::KindUnreadable => Weight::Fatal,
  }
}

pub fn heavier(left: Weight, right: Weight) -> Weight {
  match (left, right) {
    | (Weight::Fatal, _) | (_, Weight::Fatal) => Weight::Fatal,
    | (Weight::Certain, _) | (_, Weight::Certain) => Weight::Certain,
    | (Weight::Hint, _) | (_, Weight::Hint) => Weight::Hint,
    | (Weight::Free, Weight::Free) => Weight::Free,
  }
}

/// A spec weighs as much as its heaviest finding. A spec that is gone has none.
pub fn spec_weight(findings: &[Verdict]) -> Weight {
  let mut heaviest = Weight::Free;
  let mut i = 0;
  while i < findings.len() {
    heaviest = heavier(heaviest, finding_weight(findings[i]));
    i += 1;
  }
  heaviest
}

/// Whether a spec of this weight passes with this row, given what the base has for it.
pub fn list_verdict(spec: Weight, line: Row, before: Base) -> RowVerdict {
  match (spec, line, before) {
    | (Weight::Fatal, _, _) => RowVerdict::Stopped,
    | (_, Row::Broken, _) => RowVerdict::RowBroken,
    | (Weight::Free, Row::Absent, _) => RowVerdict::Clear,
    | (Weight::Free, _, _) => RowVerdict::RowUnused,
    | (Weight::Certain, Row::Absent, _) => RowVerdict::Stopped,
    | (Weight::Hint, Row::Absent, Base::NotCompared | Base::NewSpec | Base::Known(Row::Absent)) => RowVerdict::Clear,
    | (Weight::Hint, Row::Absent, Base::Known(_)) => RowVerdict::RowRemoved,
    | (_, _, Base::Known(Row::Absent)) => RowVerdict::RowAdded,
    | (_, Row::Bare, Base::NewSpec | Base::Known(Row::Reasoned)) => RowVerdict::ReasonMissing,
    | (_, _, _) => RowVerdict::Listed,
  }
}

/// The decision on one spec: whether it passes with these findings and this row.
pub fn spec_verdict(findings: &[Verdict], line: Row, before: Base) -> RowVerdict {
  list_verdict(spec_weight(findings), line, before)
}
