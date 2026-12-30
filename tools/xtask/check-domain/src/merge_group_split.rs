// SPDX-License-Identifier: Apache-2.0
//! Decisions of the split build of `merge-group-tests` and `check-tests-workspace`: the shard that
//! builds and runs each test executable, whether both shards together build what `cargo test
//! --workspace` builds (#2177), and whether the inventories of both shards list exactly that.

/// What Cargo builds a test executable from.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SuiteKind {
  /// The unit tests of a library. Cargo's `--lib` selects all of them or none.
  Lib,
  /// A `[[test]]` target. Cargo's `--test` selects every target of the workspace with the name.
  Test,
  /// Tests inside a binary, a benchmark or an example.
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Shard {
  First,
  Second,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placement {
  Run(Shard),
  /// Neither shard can select the suite.
  Unsupported,
}

/// Decides the shard of one suite. Both facts come from the name of the target, so suites with one
/// name share a shard. `pinned_second`: the name is `integration`, or a package left out of shard 1
/// has a test with the name. `low_bucket`: the hash of the name falls into the part of shard 1.
pub fn place(kind: SuiteKind, pinned_second: bool, low_bucket: bool) -> Placement {
  match kind {
    | SuiteKind::Lib => Placement::Run(Shard::First),
    | SuiteKind::Test => {
      if !pinned_second && low_bucket {
        Placement::Run(Shard::First)
      } else {
        Placement::Run(Shard::Second)
      }
    },
    | SuiteKind::Other => Placement::Unsupported,
  }
}

/// Counts of the comparison between today's build and the split build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitFacts {
  /// Test executables of today's build.
  pub suites:      u32,
  /// Units of today's build that no part builds.
  pub missing:     u32,
  /// Units of a part that today's build does not have.
  pub extra:       u32,
  /// Test executables that both shards build.
  pub built_twice: u32,
  pub unsupported: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SplitVerdict {
  Complete,
  /// Today's build has no test executable, so nothing was compared.
  Empty,
  Missing,
  Extra,
  BuiltTwice,
  Unsupported,
}

/// Names the first reason to stop. A unit built in another form is extra, and its form of today is
/// missing, so `Extra` comes first and `Missing` alone means that nothing took the place. Only
/// `Complete` lets a shard build and run its tests.
pub fn split_verdict(facts: SplitFacts) -> SplitVerdict {
  if facts.suites == 0 {
    SplitVerdict::Empty
  } else if facts.unsupported > 0 {
    SplitVerdict::Unsupported
  } else if facts.extra > 0 {
    SplitVerdict::Extra
  } else if facts.missing > 0 {
    SplitVerdict::Missing
  } else if facts.built_twice > 0 {
    SplitVerdict::BuiltTwice
  } else {
    SplitVerdict::Complete
  }
}

/// What one Cargo call builds. `suites` are the units that are test executables.
#[derive(Debug)]
pub struct Build<'a, K> {
  pub units:  &'a [K],
  pub suites: &'a [K],
}

/// Today's build and the three builds that replace it. Each slice names a unit once.
#[derive(Debug)]
pub struct SplitBuild<'a, K> {
  pub today:    Build<'a, K>,
  pub first:    Build<'a, K>,
  pub second:   Build<'a, K>,
  /// The examples and the plain libraries, which shard 1 builds and does not run.
  pub examples: &'a [K],
}

impl<'a, K: PartialEq> SplitBuild<'a, K> {
  pub fn missing(&self) -> impl Iterator<Item = &'a K> {
    let planned = [self.first.units, self.second.units, self.examples];
    self.today.units.iter().filter(move |key| !planned.iter().any(|part| part.contains(key)))
  }

  /// Each unit once, also when several parts build it.
  pub fn extra(&self) -> impl Iterator<Item = &'a K> {
    let (today, first, second) = (self.today.units, self.first.units, self.second.units);
    let second_only = second.iter().filter(move |key| !first.contains(key));
    let examples_only = self.examples.iter().filter(move |key| !first.contains(key) && !second.contains(key));
    first.iter().chain(second_only).chain(examples_only).filter(move |key| !today.contains(key))
  }

  pub fn built_twice(&self) -> impl Iterator<Item = &'a K> {
    let second = self.second.suites;
    self.first.suites.iter().filter(move |key| second.contains(key))
  }

  /// `unsupported` is the number of today's suites that `place` gives to neither shard.
  pub fn facts(&self, unsupported: u32) -> SplitFacts {
    SplitFacts {
      suites: self.today.suites.len() as u32,
      missing: self.missing().count() as u32,
      extra: self.extra().count() as u32,
      built_twice: self.built_twice().count() as u32,
      unsupported,
    }
  }
}

/// Counts of the comparison between the plans of both shards and the inventories they wrote.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InventoryFacts {
  /// Shards without an inventory.
  pub absent:    u32,
  /// Test executables in the inventory of a shard that does not build them.
  pub unplanned: u32,
  /// Test executables that are not in the inventory of the shard that builds them.
  pub missing:   u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryVerdict {
  Complete,
  Absent,
  Unplanned,
  Missing,
}

/// Names the first reason to stop. Only `Complete` lets `check-tests` join both inventories. The
/// executables of an absent inventory are missing too, so `Absent` comes first.
pub fn inventory_verdict(facts: InventoryFacts) -> InventoryVerdict {
  if facts.absent > 0 {
    InventoryVerdict::Absent
  } else if facts.unplanned > 0 {
    InventoryVerdict::Unplanned
  } else if facts.missing > 0 {
    InventoryVerdict::Missing
  } else {
    InventoryVerdict::Complete
  }
}

/// What one shard builds, and the test executables in its inventory when it left one. Each slice
/// names an executable once.
#[derive(Debug)]
pub struct ShardInventory<'a, K> {
  pub planned: &'a [K],
  pub listed:  Option<&'a [K]>,
}

impl<'a, K: PartialEq> ShardInventory<'a, K> {
  pub fn missing(&self) -> impl Iterator<Item = &'a K> {
    let listed = self.listed.unwrap_or_default();
    self.planned.iter().filter(move |key| !listed.contains(key))
  }

  pub fn unplanned(&self) -> impl Iterator<Item = &'a K> {
    let planned = self.planned;
    self.listed.unwrap_or_default().iter().filter(move |key| !planned.contains(key))
  }
}

/// An executable in the wrong inventory counts as unplanned there and as missing in its own.
pub fn inventory_facts<K: PartialEq>(shards: &[ShardInventory<'_, K>; 2]) -> InventoryFacts {
  InventoryFacts {
    absent:    shards.iter().filter(|shard| shard.listed.is_none()).count() as u32,
    unplanned: shards.iter().map(|shard| shard.unplanned().count() as u32).sum(),
    missing:   shards.iter().map(|shard| shard.missing().count() as u32).sum(),
  }
}
