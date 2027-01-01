// SPDX-License-Identifier: Apache-2.0
//! Decides how many shards a test matrix of `ci.yml` gets, and which shard runs each of its items.
//! A repository variable may name the number. Without one, the measured weights of the items give
//! it. The jobs of `matrix-plan` and the shards themselves compute the same plan from the same
//! committed data.

/// Runners of the `fraktor-pr` pool.
pub const RUNNERS: u32 = 38;

/// Pull requests that may be Ready at the same time (`DRAFT_READY_MAX_ACTIVE_READY`).
pub const READY: u32 = 4;

/// Seconds of work for one shard. With about three minutes of setup, a shard then ends after 12
/// minutes, well before its limit of 30.
pub const BUDGET: u64 = 540;

/// The number of shards. A power of two, so that a step to the next number doubles the shards.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MatrixSize {
  One,
  Two,
  Four,
  Eight,
  Sixteen,
}

impl MatrixSize {
  pub const ALL: [Self; 5] = [Self::One, Self::Two, Self::Four, Self::Eight, Self::Sixteen];

  pub fn of(number: u32) -> Option<Self> {
    match number {
      | 1 => Some(Self::One),
      | 2 => Some(Self::Two),
      | 4 => Some(Self::Four),
      | 8 => Some(Self::Eight),
      | 16 => Some(Self::Sixteen),
      | _ => None,
    }
  }

  pub fn number(self) -> u32 {
    match self {
      | Self::One => 1,
      | Self::Two => 2,
      | Self::Four => 4,
      | Self::Eight => 8,
      | Self::Sixteen => 16,
    }
  }

  /// The smallest size with `needed` shards, or the largest size.
  pub fn at_least(needed: u64) -> Self {
    if needed <= 1 {
      Self::One
    } else if needed <= 2 {
      Self::Two
    } else if needed <= 4 {
      Self::Four
    } else if needed <= 8 {
      Self::Eight
    } else {
      Self::Sixteen
    }
  }

  /// The largest size that does not pass `limit`. A matrix has one shard at least.
  pub fn at_most(limit: u64) -> Self {
    if limit < 2 {
      Self::One
    } else if limit < 4 {
      Self::Two
    } else if limit < 8 {
      Self::Four
    } else if limit < 16 {
      Self::Eight
    } else {
      Self::Sixteen
    }
  }
}

/// What the repository variable of a matrix says.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Setting {
  /// Unset or empty.
  Automatic,
  Shards(u32),
}

/// What a part of the work takes on a runner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cost {
  /// Seconds for all that the number of tests does not change: the builds above all.
  pub base:    u64,
  /// Seconds of the longest test. A pool of tests never ends before it.
  pub longest: u64,
  /// Hundredths of a second that each test adds to the pool.
  pub test:    u64,
}

/// A part of the work that one shard runs as a whole.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Item {
  /// Seconds.
  pub weight: u64,
  /// The shard that runs the item, counted from 1. 0 before `assign`.
  pub shard:  u32,
}

/// `a + b`, or `u64::MAX` when the sum does not fit.
fn add_capped(a: u64, b: u64) -> u64 {
  if a > u64::MAX - b {
    u64::MAX
  } else {
    a + b
  }
}

/// The seconds of `work` hundredths of a second, rounded up, or `u64::MAX` when they do not fit.
fn seconds(work: u128) -> u64 {
  let whole = if work == 0 { 0 } else { (work - 1) / 100 + 1 };
  if whole > u64::MAX as u128 {
    u64::MAX
  } else {
    whole as u64
  }
}

/// `n / d` rounded up. A divisor of 0 counts as 1.
fn ceil_div(n: u64, d: u64) -> u64 {
  if n == 0 {
    0
  } else if d <= 1 {
    n
  } else {
    (n - 1) / d + 1
  }
}

/// The seconds of a part with so many tests, capped at `u64::MAX`.
pub fn weight(cost: Cost, tests: u64) -> u64 {
  let pool = seconds(tests as u128 * cost.test as u128);
  add_capped(cost.base, if pool > cost.longest { pool } else { cost.longest })
}

/// The sum of the weights, capped at `u64::MAX`.
pub fn total(items: &[Item]) -> u64 {
  let mut sum = 0;
  let mut i = 0;
  while i < items.len() {
    sum = add_capped(sum, items[i].weight);
    i += 1;
  }
  sum
}

/// The largest weight, or 0 without an item.
pub fn heaviest(items: &[Item]) -> u64 {
  let mut max = 0;
  let mut i = 0;
  while i < items.len() {
    if items[i].weight > max {
      max = items[i].weight;
    }
    i += 1;
  }
  max
}

/// The shards that the work can use. No shard ends before the heaviest item, so a budget below that
/// item would only add shards that wait. Without a capped sum this is at most the number of items.
fn needed(items: &[Item], budget: u64) -> u64 {
  let max = heaviest(items);
  let share = if max > budget { max } else { budget };
  ceil_div(total(items), share)
}

/// The number of shards that the weights ask for. It is at most the runners that each Ready pull
/// request has when they share the pool evenly.
pub fn automatic(items: &[Item], budget: u64) -> MatrixSize {
  let wanted = MatrixSize::at_least(needed(items, budget));
  let most = MatrixSize::at_most((RUNNERS / READY) as u64);
  if wanted.number() <= most.number() {
    wanted
  } else {
    most
  }
}

/// The number of shards, or `None` when the variable names no size. A variable is not clamped.
pub fn size(setting: Setting, items: &[Item], budget: u64) -> Option<MatrixSize> {
  match setting {
    | Setting::Automatic => Some(automatic(items, budget)),
    | Setting::Shards(number) => MatrixSize::of(number),
  }
}

/// The weight that `shard` has so far, capped at `u64::MAX`.
pub fn load(items: &[Item], shard: u32) -> u64 {
  let mut sum = 0;
  let mut i = 0;
  while i < items.len() {
    if items[i].shard == shard {
      sum = add_capped(sum, items[i].weight);
    }
    i += 1;
  }
  sum
}

/// The first shard with the smallest load.
fn lightest(items: &[Item], count: u32) -> u32 {
  let mut best = 1;
  let mut shard = 1;
  while shard < count {
    shard += 1;
    if load(items, shard) < load(items, best) {
      best = shard;
    }
  }
  best
}

/// The first of the heaviest items without a shard, or the number of items when each has one.
fn next(items: &[Item]) -> usize {
  let mut best = items.len();
  let mut i = 0;
  while i < items.len() {
    if items[i].shard == 0 && (best >= items.len() || items[i].weight > items[best].weight) {
      best = i;
    }
    i += 1;
  }
  best
}

/// Gives each item a shard: the heaviest item first, each to the shard with the smallest load
/// (longest processing time first). The result depends only on the weights, their order and `size`.
pub fn assign(items: &mut [Item], size: MatrixSize) {
  let mut i = 0;
  while i < items.len() {
    items[i].shard = 0;
    i += 1;
  }
  let mut heaviest_left = next(items);
  while heaviest_left < items.len() {
    items[heaviest_left].shard = lightest(items, size.number());
    heaviest_left = next(items);
  }
}
