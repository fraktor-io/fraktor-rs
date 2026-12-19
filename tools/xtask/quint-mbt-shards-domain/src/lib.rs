// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Which shard of ci.yml's `quint (mbt)` job runs each MBT replay registered for job `quint`
//! (#1691). The kernel replays are split by `scripts/mbt_test_selection.py`. Every other replay
//! runs in the shard that owns its package, through the kind of target it names, so a new
//! registration is run without naming it here.

/// The number of `quint (mbt)` shards in ci.yml.
pub const SHARDS: u32 = 3;

/// A package whose ignored MBT replays one shard runs, outside the kernel pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Package {
  /// `fraktor-testkit`
  Testkit,
  /// `fraktor-actor`
  Actor,
}

/// The shard that runs the replays of `unit`.
pub fn owner(unit: Package) -> u32 {
  match unit {
    | Package::Testkit => 1,
    | Package::Actor => 3,
  }
}

/// What `cargo metadata --no-deps` says about the target a registration names in its package.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
  /// The library of the package.
  Lib,
  /// An integration test of the package.
  Test,
  /// The package has no target of that name, or no target of either kind.
  Absent,
}

/// Facts about one registration of `mbt-replays/` with job `quint`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Registration {
  /// It names a `manifest` (the kernel source tests) instead of a `package`.
  pub by_manifest: bool,
  /// The owned unit its package is, or `None` for a package no shard of this job owns.
  pub unit:        Option<Package>,
  pub target:      Target,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Placement {
  /// Split across every shard by `scripts/mbt_test_selection.py`.
  KernelPool,
  /// Run by `cargo test -p <package> --lib _mbt_test:: -- --ignored` in the given shard.
  Lib(u32),
  /// Run by `cargo test -p <package> --test <target> -- --ignored` in the given shard.
  Test(u32),
  /// A package of another step of ci.yml, such as `Typed delivery MBT`.
  Elsewhere,
  /// The registered target does not exist: the run fails instead of skipping the replay.
  Missing,
}

/// Where the replay of `registration` runs.
pub fn place(registration: Registration) -> Placement {
  if registration.by_manifest {
    return Placement::KernelPool;
  }
  match registration.target {
    | Target::Absent => Placement::Missing,
    | Target::Lib => match registration.unit {
      | Some(unit) => Placement::Lib(owner(unit)),
      | None => Placement::Elsewhere,
    },
    | Target::Test => match registration.unit {
      | Some(unit) => Placement::Test(owner(unit)),
      | None => Placement::Elsewhere,
    },
  }
}

/// `QUINT_SHARD` and `QUINT_SHARDS` name one of the shards.
#[expect(clippy::manual_range_contains, reason = "Aeneas extracts comparisons, not RangeInclusive::contains")]
pub fn accepts(shard: u32, shards: u32) -> bool {
  shards == SHARDS && 1 <= shard && shard <= SHARDS
}

/// Shard `shard` runs a replay placed at `placement` by its own command. Every shard runs its
/// part of the kernel pool.
pub fn runs_on(placement: Placement, shard: u32) -> bool {
  match placement {
    | Placement::KernelPool => true,
    | Placement::Lib(owner) | Placement::Test(owner) => owner == shard,
    | Placement::Elsewhere | Placement::Missing => false,
  }
}
