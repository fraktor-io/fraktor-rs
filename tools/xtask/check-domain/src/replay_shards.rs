// SPDX-License-Identifier: Apache-2.0
//! Decides which shard runs a suite of `xtask replay-pool`. Two jobs of `ci.yml` run the suites:
//! `quint` generates the traces of the Quint specs (#2164), and `itf-mbt` reads them from
//! `itf-cache/` (#3430).

/// The matrix of `scripts/ci_quint_parts.py` has the same number of shards.
pub const SHARDS: usize = 6;

/// The matrix of the `itf-mbt` job has the same number of shards.
pub const CACHED_SHARDS: usize = 4;

/// The shard of the `quint` job that runs a suite.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shards {
  /// Each shard takes every `SHARDS`th test.
  Each,
  One(usize),
}

/// The crates that a suite tests.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Group {
  Actor,
  /// The crates `crates/actor/adaptor-*`.
  ActorAdaptor,
  ActorTyped,
  Config,
  Coordination,
  Edge,
  /// `tools/kernel-source-tests`, which compiles the sources of the actor kernel.
  KernelSource,
  Persistence,
  Remote,
  Stream,
  /// The other workspaces under `tools/`.
  Tools,
}

impl Group {
  /// The shard of the `itf-mbt` job that runs the group. No suite is built on two shards. The
  /// groups are placed so that all shards take about as long. Coordination stays with the actor
  /// crates, because both need the actor kernel without features.
  pub const fn cached_shard(self) -> usize {
    match self {
      | Self::ActorAdaptor | Self::Edge | Self::Remote => 1,
      | Self::Actor | Self::Coordination | Self::Stream => 2,
      | Self::ActorTyped | Self::Persistence => 3,
      | Self::Config | Self::KernelSource | Self::Tools => 4,
    }
  }
}

/// One shard of a job.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shard {
  /// Of the `quint` job.
  Live(usize),
  /// Of the `itf-mbt` job.
  Cached(usize),
}

impl Shard {
  /// The shard of the same job that runs all tests of a suite. Without one, each shard runs a part.
  pub fn owner(self, shards: Shards, group: Group) -> Option<usize> {
    match (self, shards) {
      | (Self::Cached(_), _) => Some(group.cached_shard()),
      | (Self::Live(_), Shards::One(owner)) => Some(owner),
      | (Self::Live(_), Shards::Each) => None,
    }
  }

  pub fn runs(self, shards: Shards, group: Group) -> bool {
    let (Self::Live(number) | Self::Cached(number)) = self;
    match self.owner(shards, group) {
      | Some(owner) => owner == number,
      | None => true,
    }
  }

  /// The number of the shard when it runs only its part of the tests of a suite.
  pub fn part_of(self, shards: Shards, group: Group) -> Option<usize> {
    let (Self::Live(number) | Self::Cached(number)) = self;
    match self.owner(shards, group) {
      | Some(_) => None,
      | None => Some(number),
    }
  }

  /// The number of the shard and of all shards of its job.
  pub const fn numbers(self) -> [usize; 2] {
    match self {
      | Self::Live(shard) => [shard, SHARDS],
      | Self::Cached(shard) => [shard, CACHED_SHARDS],
    }
  }
}
