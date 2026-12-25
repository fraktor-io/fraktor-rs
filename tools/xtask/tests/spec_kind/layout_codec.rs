// SPDX-License-Identifier: Apache-2.0
//! String/enum codecs for `spec_layout_mbt.rs` (#2846).

use spec_kind_domain::{
  layout::{
    CrateRole, LockFileVerdict, LockRowOrder, OwningCrateVerdict, ReplayTarget, RowAdditionVerdict, SpecRatchetVerdict,
    SpecSubdir, SpecSuffix,
  },
  Kind,
};

pub fn parse_kind(s: &str) -> Kind {
  match s {
    | "interface" => Kind::Interface,
    | "boundary" => Kind::Boundary,
    | "impl" => Kind::Impl,
    | other => panic!("unknown kind `{other}`"),
  }
}

pub fn parse_subdir(s: &str) -> SpecSubdir {
  match s {
    | "interface" => SpecSubdir::Interface,
    | "boundary" => SpecSubdir::Boundary,
    | "impl" => SpecSubdir::Impl,
    | "other" => SpecSubdir::Other,
    | other => panic!("unknown subdir `{other}`"),
  }
}

pub fn parse_suffix(s: &str) -> SpecSuffix {
  match s {
    | "contract" => SpecSuffix::Contract,
    | "boundary" => SpecSuffix::Boundary,
    | "impl" => SpecSuffix::Impl,
    | "other" => SpecSuffix::Other,
    | other => panic!("unknown suffix `{other}`"),
  }
}

pub fn parse_role(s: &str) -> CrateRole {
  match s {
    | "bundle" => CrateRole::Bundle,
    | "kernel" => CrateRole::Kernel,
    | "other" => CrateRole::Other,
    | other => panic!("unknown role `{other}`"),
  }
}

pub fn parse_target(s: &str) -> ReplayTarget {
  match s {
    | "none_or_multiple" => ReplayTarget::NoneOrMultiple,
    | "same_crate" => ReplayTarget::SameCrate,
    | "sibling_bundle" => ReplayTarget::SiblingBundle,
    | "other_product_crate" => ReplayTarget::OtherProductCrate,
    | "unknown_crate" => ReplayTarget::UnknownCrate,
    | other => panic!("unknown target `{other}`"),
  }
}

pub fn owning_label(v: OwningCrateVerdict) -> &'static str {
  match v {
    | OwningCrateVerdict::Allowed => "allowed",
    | OwningCrateVerdict::BundleReplayTargetsOther => "bundle_replay_targets_other",
    | OwningCrateVerdict::BundleMissingSrcModule => "bundle_missing_src_module",
    | OwningCrateVerdict::ReplayTargetsOtherCrate => "replay_targets_other_crate",
  }
}

pub fn order_label(v: LockRowOrder) -> &'static str {
  match v {
    | LockRowOrder::Ok => "ok",
    | LockRowOrder::Duplicate => "duplicate",
    | LockRowOrder::Unsorted => "unsorted",
  }
}

pub fn lock_file_label(v: LockFileVerdict) -> &'static str {
  match v {
    | LockFileVerdict::Ok => "ok",
    | LockFileVerdict::LockGone => "lock_gone",
    | LockFileVerdict::EpochDowngrade => "epoch_downgrade",
  }
}

pub fn row_add_label(v: RowAdditionVerdict) -> &'static str {
  match v {
    | RowAdditionVerdict::Allowed => "allowed",
    | RowAdditionVerdict::RowAdded => "row_added",
  }
}

pub fn ratchet_label(v: SpecRatchetVerdict) -> &'static str {
  match v {
    | SpecRatchetVerdict::Clear => "clear",
    | SpecRatchetVerdict::RowUnused => "row_unused",
    | SpecRatchetVerdict::UnlistedViolation => "unlisted_violation",
    | SpecRatchetVerdict::Touched => "touched",
    | SpecRatchetVerdict::Grandfathered => "grandfathered",
  }
}
