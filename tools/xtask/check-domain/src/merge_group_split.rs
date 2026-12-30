// SPDX-License-Identifier: Apache-2.0
//! Decisions of the split build of `merge-group-tests` and `check-tests-workspace`: how many shards
//! there may be, the shard that builds and runs each test executable, whether all shards together
//! build what `cargo test --workspace` builds (#2177), and whether the inventories of the shards of
//! `check-tests-workspace` list exactly that.

/// The number of shards. `MERGE_GROUP_TEST_SHARDS` gives that of `merge-group-tests`, and
/// `matrix_plan` that of `check-tests-workspace`, which may also have one shard: that one builds
/// the whole workspace, so nothing is split. A power of two, so that a step to the next number
/// doubles the shards.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ShardCount {
  Two,
  Four,
  Eight,
  Sixteen,
}

impl ShardCount {
  pub const ALL: [Self; 4] = [Self::Two, Self::Four, Self::Eight, Self::Sixteen];

  pub fn of(number: u32) -> Option<Self> {
    match number {
      | 2 => Some(Self::Two),
      | 4 => Some(Self::Four),
      | 8 => Some(Self::Eight),
      | 16 => Some(Self::Sixteen),
      | _ => None,
    }
  }

  pub fn number(self) -> u32 {
    match self {
      | Self::Two => 2,
      | Self::Four => 4,
      | Self::Eight => 8,
      | Self::Sixteen => 16,
    }
  }
}

/// One shard, counted from 1.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Shard {
  number: u32,
}

impl Shard {
  /// Builds the unit tests of the libraries, and what no shard runs: the examples and the libraries
  /// without their unit tests.
  pub const FIRST: Self = Self { number: 1 };

  pub fn of(number: u32, count: ShardCount) -> Option<Self> {
    if number >= 1 && number <= count.number() {
      Some(Self { number })
    } else {
      None
    }
  }

  pub fn number(self) -> u32 {
    self.number
  }
}

/// A test executable, with what decides its shard.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Suite {
  /// The unit tests of a library. Cargo's `--lib` selects those of every package.
  Lib,
  /// A `[[test]]` target whose name a package that shard 1 leaves out has too.
  Held,
  /// The `[[test]]` target `integration`, with the slot of its package. Several packages have it
  /// and its tests take most of the time, so from four shards on a shard takes it from some
  /// packages and leaves the others out.
  Integration { slot: u8 },
  /// Any other `[[test]]` target, with the first byte of the hash of its name. Cargo's `--test`
  /// selects a name in every package, so targets with one name share a shard.
  Named { bucket: u8 },
  /// Tests inside a binary, a benchmark or an example.
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placement {
  Run(Shard),
  /// No shard can select the suite.
  Unsupported,
}

/// How the shards divide the suites. The first `named` shards take the libraries and the names, and
/// the `integration` shards after them take nothing but `integration`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Layout {
  named:         u32,
  /// 0: shard 2 takes `integration` of every package beside its names.
  integration:   u32,
  /// Shard 1 takes the buckets below this. It has the libraries and the examples too.
  first_buckets: u8,
}

/// Balances time only; every layout is complete. Measured over 20 merge groups on 2026-12-30.
fn layout(count: ShardCount) -> Layout {
  match count {
    | ShardCount::Two => Layout { named: 2, integration: 0, first_buckets: 192 },
    | ShardCount::Four => Layout { named: 2, integration: 2, first_buckets: 96 },
    | ShardCount::Eight => Layout { named: 4, integration: 4, first_buckets: 16 },
    | ShardCount::Sixteen => Layout { named: 12, integration: 4, first_buckets: 16 },
  }
}

/// Decides the shard of one suite.
pub fn place(suite: Suite, count: ShardCount) -> Placement {
  let Layout { named, integration, first_buckets } = layout(count);
  match suite {
    | Suite::Lib => Placement::Run(Shard { number: 1 }),
    | Suite::Held => Placement::Run(Shard { number: 2 }),
    | Suite::Integration { slot } => {
      if integration == 0 {
        Placement::Run(Shard { number: 2 })
      } else {
        Placement::Run(Shard { number: named + 1 + slot as u32 % integration })
      }
    },
    | Suite::Named { bucket } => {
      if bucket < first_buckets {
        Placement::Run(Shard { number: 1 })
      } else {
        Placement::Run(Shard { number: 2 + bucket as u32 % (named - 1) })
      }
    },
    | Suite::Other => Placement::Unsupported,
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
  /// Test executables that more than one shard builds.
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

/// Today's build and the builds that replace it. Each slice names a unit once.
#[derive(Debug)]
pub struct SplitBuild<'a, K> {
  pub today:    Build<'a, K>,
  pub shards:   &'a [Build<'a, K>],
  /// The examples and the plain libraries, which shard 1 builds and does not run.
  pub examples: &'a [K],
}

impl<'a, K: PartialEq> SplitBuild<'a, K> {
  /// The units of each shard, and last those of the examples.
  fn parts(&self) -> impl Iterator<Item = &'a [K]> + Clone {
    self.shards.iter().map(|shard| shard.units).chain([self.examples])
  }

  pub fn missing(&self) -> impl Iterator<Item = &'a K> {
    let parts = self.parts();
    self.today.units.iter().filter(move |key| !parts.clone().any(|part| part.contains(key)))
  }

  /// Each unit once, also when several parts build it.
  pub fn extra(&self) -> impl Iterator<Item = &'a K> {
    let (today, parts) = (self.today.units, self.parts());
    parts.clone().enumerate().flat_map(move |(at, part)| {
      let earlier = parts.clone().take(at);
      part.iter().filter(move |key| !today.contains(key) && !earlier.clone().any(|part| part.contains(key)))
    })
  }

  /// Each test executable once, also when more than two shards build it.
  pub fn built_twice(&self) -> impl Iterator<Item = &'a K> {
    let shards = self.shards;
    shards.iter().enumerate().flat_map(move |(at, shard)| {
      let (earlier, later) = (&shards[..at], &shards[at + 1..]);
      let built = |shards: &[Build<'a, K>], key: &K| shards.iter().any(|shard| shard.suites.contains(key));
      shard.suites.iter().filter(move |key| built(later, key) && !built(earlier, key))
    })
  }

  /// `unsupported` is the number of today's suites that `place` gives to no shard.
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

/// Counts of the comparison between the plans of the shards of `check-tests-workspace` and the
/// inventories they wrote.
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

/// Names the first reason to stop. Only `Complete` lets `check-tests` join the inventories. The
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
pub fn inventory_facts<K: PartialEq>(shards: &[ShardInventory<'_, K>]) -> InventoryFacts {
  InventoryFacts {
    absent:    shards.iter().filter(|shard| shard.listed.is_none()).count() as u32,
    unplanned: shards.iter().map(|shard| shard.unplanned().count() as u32).sum(),
    missing:   shards.iter().map(|shard| shard.missing().count() as u32).sum(),
  }
}
