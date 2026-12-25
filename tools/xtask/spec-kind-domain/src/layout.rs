// SPDX-License-Identifier: Apache-2.0
//! Pure owning-crate `specs/{interface,boundary,impl}/` layout, filename-convention, and
//! `docs/verification/spec-layout.lock` ratchet decisions (#2782, #2846).

mod crate_role;
pub use crate_role::CrateRole;
mod layout_check;
pub use layout_check::LayoutCheck;
mod lock_file_verdict;
pub use lock_file_verdict::LockFileVerdict;
mod lock_row_order;
pub use lock_row_order::LockRowOrder;
mod owning_crate_verdict;
pub use owning_crate_verdict::OwningCrateVerdict;
mod replay_target;
pub use replay_target::ReplayTarget;
mod row_addition_verdict;
pub use row_addition_verdict::RowAdditionVerdict;
mod spec_ratchet_verdict;
pub use spec_ratchet_verdict::SpecRatchetVerdict;
mod spec_subdir;
pub use spec_subdir::SpecSubdir;
mod spec_suffix;
pub use spec_suffix::SpecSuffix;

use crate::Kind;

/// Current epoch of `docs/verification/spec-layout.lock`.
pub const CURRENT_LOCK_EPOCH: u32 = 2;

/// Whether the observed subdirectory under `specs/` matches the declared `spec-kind`.
pub fn subdir_matches(claim: Kind, observed: SpecSubdir) -> bool {
  matches!(
    (claim, observed),
    (Kind::Interface, SpecSubdir::Interface) | (Kind::Boundary, SpecSubdir::Boundary) | (Kind::Impl, SpecSubdir::Impl)
  )
}

/// Whether the observed filename suffix matches the declared `spec-kind`.
pub fn suffix_matches(claim: Kind, observed: SpecSuffix) -> bool {
  matches!(
    (claim, observed),
    (Kind::Interface, SpecSuffix::Contract) | (Kind::Boundary, SpecSuffix::Boundary) | (Kind::Impl, SpecSuffix::Impl)
  )
}

/// Owning-crate placement decision for one crate spec (Rules 3a and 3b).
pub fn judge_owning_crate(
  claim: Kind,
  crate_role: CrateRole,
  has_sibling_kernel: bool,
  matches_bundle_src: bool,
  replay_target: ReplayTarget,
) -> OwningCrateVerdict {
  match crate_role {
    | CrateRole::Bundle => match replay_target {
      | ReplayTarget::OtherProductCrate | ReplayTarget::UnknownCrate | ReplayTarget::SiblingBundle => {
        OwningCrateVerdict::BundleReplayTargetsOther
      },
      | ReplayTarget::NoneOrMultiple | ReplayTarget::SameCrate => {
        if has_sibling_kernel && !matches_bundle_src {
          OwningCrateVerdict::BundleMissingSrcModule
        } else {
          OwningCrateVerdict::Allowed
        }
      },
    },
    | CrateRole::Kernel => match (claim, replay_target) {
      | (Kind::Impl, ReplayTarget::OtherProductCrate) => OwningCrateVerdict::ReplayTargetsOtherCrate,
      | (Kind::Boundary, ReplayTarget::OtherProductCrate | ReplayTarget::SiblingBundle) => {
        OwningCrateVerdict::ReplayTargetsOtherCrate
      },
      | _ => OwningCrateVerdict::Allowed,
    },
    | CrateRole::Other => match (claim, replay_target) {
      | (Kind::Impl | Kind::Boundary, ReplayTarget::OtherProductCrate | ReplayTarget::SiblingBundle) => {
        OwningCrateVerdict::ReplayTargetsOtherCrate
      },
      | _ => OwningCrateVerdict::Allowed,
    },
  }
}

/// Evaluates subdirectory, filename suffix, and owning-crate placement for one crate spec.
pub fn check_layout(
  claim: Kind,
  observed_subdir: SpecSubdir,
  observed_suffix: SpecSuffix,
  crate_role: CrateRole,
  has_sibling_kernel: bool,
  matches_bundle_src: bool,
  replay_target: ReplayTarget,
) -> LayoutCheck {
  LayoutCheck {
    subdir_ok:    subdir_matches(claim, observed_subdir),
    suffix_ok:    suffix_matches(claim, observed_suffix),
    owning_crate: judge_owning_crate(claim, crate_role, has_sibling_kernel, matches_bundle_src, replay_target),
  }
}

/// Whether a [`LayoutCheck`] reports at least one layout violation.
pub fn has_layout_violation(check: LayoutCheck) -> bool {
  !check.subdir_ok || !check.suffix_ok || !matches!(check.owning_crate, OwningCrateVerdict::Allowed)
}

/// Whether layout evaluation should run for this tree.
pub fn should_evaluate_layout(force_check: bool, has_lock: bool, base_has_lock: bool) -> bool {
  force_check || has_lock || base_has_lock
}

/// Ordering and uniqueness check for one lockfile row.
pub fn judge_lock_row_order(already_seen: bool, less_than_prev: bool) -> LockRowOrder {
  if already_seen {
    LockRowOrder::Duplicate
  } else if less_than_prev {
    LockRowOrder::Unsorted
  } else {
    LockRowOrder::Ok
  }
}

/// Whether the lockfile is performing a valid one-time epoch upgrade to [`CURRENT_LOCK_EPOCH`].
pub fn is_epoch_upgrade(base_epoch: u32, here_epoch: u32) -> bool {
  base_epoch > 0 && base_epoch < CURRENT_LOCK_EPOCH && here_epoch == CURRENT_LOCK_EPOCH
}

/// Whole-lockfile presence and epoch check.
pub fn judge_lock_file(has_lock: bool, base_has_lock: bool, base_epoch: u32, here_epoch: u32) -> LockFileVerdict {
  if base_has_lock && !has_lock {
    LockFileVerdict::LockGone
  } else if has_lock && base_epoch > 0 && here_epoch < base_epoch {
    LockFileVerdict::EpochDowngrade
  } else {
    LockFileVerdict::Ok
  }
}

/// Whether an empty lockfile warning should be emitted.
pub fn warns_empty_lock(has_lock: bool, here_lock_empty: bool) -> bool {
  has_lock && here_lock_empty
}

/// Whether adding a row to `docs/verification/spec-layout.lock` relative to base is permitted.
pub fn judge_row_addition(
  base_has_lock: bool,
  in_base_lock: bool,
  in_here_lock: bool,
  epoch_upgrade: bool,
  existed_in_base: bool,
  matched_in_base: bool,
) -> RowAdditionVerdict {
  if base_has_lock && in_here_lock && !in_base_lock {
    if epoch_upgrade && existed_in_base && !matched_in_base {
      RowAdditionVerdict::Allowed
    } else {
      RowAdditionVerdict::RowAdded
    }
  } else {
    RowAdditionVerdict::Allowed
  }
}

/// Per-spec ratchet decision combining layout violation status, lockfile membership, and
/// modification state relative to base.
pub fn judge_spec_ratchet(has_violation: bool, in_here_lock: bool, modified_since_base: bool) -> SpecRatchetVerdict {
  match (has_violation, in_here_lock, modified_since_base) {
    | (false, false, _) => SpecRatchetVerdict::Clear,
    | (false, true, _) => SpecRatchetVerdict::RowUnused,
    | (true, false, _) => SpecRatchetVerdict::UnlistedViolation,
    | (true, true, true) => SpecRatchetVerdict::Touched,
    | (true, true, false) => SpecRatchetVerdict::Grandfathered,
  }
}
