// SPDX-License-Identifier: Apache-2.0
//! Decides which shard runs a suite of `xtask replay-pool`. Two jobs of `ci.yml` run the suites:
//! `quint` generates the traces of the Quint specs (#2164), and `itf-mbt` reads them from
//! `itf-cache/` (#3430). A table gives a suite its shard of `quint`, and `matrix_plan` gives it its
//! shard of `itf-mbt`.

/// The shards of the `quint` job. The matrix of `scripts/ci_quint_parts.py` has the same number.
pub const SHARDS: usize = 6;

/// The shard of a job that runs a suite.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shards {
  /// Each shard takes a part of the tests, by turns.
  Each,
  One(usize),
}

impl Shards {
  /// The shard that runs all tests of the suite. Without one, each shard runs a part.
  pub fn owner(self) -> Option<usize> {
    match self {
      | Self::Each => None,
      | Self::One(owner) => Some(owner),
    }
  }
}

/// The crates that a suite tests. No group is built on two shards of `itf-mbt`.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Group {
  /// Also the coordination crates: both need the actor kernel without features.
  Actor,
  /// The crates `crates/actor/adaptor-*`.
  ActorAdaptor,
  ActorTyped,
  Edge,
  /// `tools/kernel-source-tests`, which compiles the sources of the actor kernel.
  KernelSource,
  Persistence,
  Remote,
  /// The stream kernel, its bundle and its adaptors.
  Stream,
  /// The crates on top of the stream kernel: its typed crates, its testkit, and its hosts under
  /// `tools/`. Each builds the kernels with features of its own.
  StreamUsers,
  /// The other workspaces under `tools/`.
  Tools,
}

impl Group {
  pub const ALL: [Self; 10] = [
    Self::Actor,
    Self::ActorAdaptor,
    Self::ActorTyped,
    Self::Edge,
    Self::KernelSource,
    Self::Persistence,
    Self::Remote,
    Self::Stream,
    Self::StreamUsers,
    Self::Tools,
  ];
}

/// One shard of a job, counted from 1.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Shard {
  pub number: usize,
  /// The shards of the job.
  pub shards: usize,
}

impl Shard {
  /// The shard runs the suite, or a part of its tests.
  pub fn runs(self, shards: Shards) -> bool {
    match shards {
      | Shards::Each => true,
      | Shards::One(owner) => owner == self.number,
    }
  }

  /// Another shard of the job runs every test of a suite that has this owner. An owner that the job
  /// does not have runs nothing.
  pub fn leaves_to_another(self, owner: usize) -> bool {
    1 <= owner && owner <= self.shards && owner != self.number
  }

  /// The number of the shard when it runs only its part of the tests of a suite.
  pub fn part_of(self, shards: Shards) -> Option<usize> {
    match shards {
      | Shards::Each => Some(self.number),
      | Shards::One(_) => None,
    }
  }
}
