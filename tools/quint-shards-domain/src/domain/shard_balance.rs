/// `a + b`, or `u64::MAX` when the sum does not fit.
fn add_capped(a: u64, b: u64) -> u64 {
  if a > u64::MAX - b {
    u64::MAX
  } else {
    a + b
  }
}

/// `a * b`, or `u64::MAX` when the product does not fit.
fn mul_capped(a: u64, b: u64) -> u64 {
  if a == 0 {
    0
  } else if b > u64::MAX / a {
    u64::MAX
  } else {
    a * b
  }
}

/// `d`, or 1 when it is 0.
fn at_least_one(d: u64) -> u64 {
  if d == 0 {
    1
  } else {
    d
  }
}

/// `n / d` rounded up. A divisor of 0 counts as 1.
fn ceil_div(n: u64, d: u64) -> u64 {
  if n == 0 {
    0
  } else {
    (n - 1) / at_least_one(d) + 1
  }
}

/// The sum of the weights, capped at `u64::MAX`.
pub fn total_weight(weights: &[u64]) -> u64 {
  let mut total = 0;
  let mut i = 0;
  while i < weights.len() {
    total = add_capped(total, weights[i]);
    i += 1;
  }
  total
}

/// The largest weight, or 0 when there is none.
pub fn max_weight(weights: &[u64]) -> u64 {
  let mut max = 0;
  let mut i = 0;
  while i < weights.len() {
    if weights[i] > max {
      max = weights[i];
    }
    i += 1;
  }
  max
}

/// An item is an outlier when it alone takes longer than the budget.
pub fn is_outlier(weight: u64, budget: u64) -> bool {
  weight > budget
}

/// How many items are outliers.
pub fn outlier_count(weights: &[u64], budget: u64) -> usize {
  let mut count = 0;
  let mut i = 0;
  while i < weights.len() {
    if is_outlier(weights[i], budget) {
      count += 1;
    }
    i += 1;
  }
  count
}

/// The balanced share of one worker: the total spread evenly over the
/// `shards * workers` slots, rounded up. No split finishes sooner.
pub fn balanced_share(weights: &[u64], shards: u64, workers: u64) -> u64 {
  ceil_div(total_weight(weights), mul_capped(shards, workers))
}

/// The wall-clock floor of a split: the heaviest item or the balanced share,
/// whichever is larger.
pub fn wall_floor(weights: &[u64], shards: u64, workers: u64) -> u64 {
  let max = max_weight(weights);
  let share = balanced_share(weights, shards, workers);
  if max > share {
    max
  } else {
    share
  }
}

/// `k_eff`: the fewest shards whose floor is the heaviest item, at least 1,
/// and at most the item count when `workers` is positive. From there on,
/// another shard cannot lower the floor.
pub fn effective_shards(weights: &[u64], workers: u64) -> u64 {
  let max = max_weight(weights);
  if max == 0 {
    return 1;
  }
  let shards = ceil_div(total_weight(weights), mul_capped(max, workers));
  if shards == 0 {
    1
  } else {
    shards
  }
}

/// More shards than `k_eff`: the extra shards take runners without lowering the floor.
pub fn over_sharded(weights: &[u64], shards: u64, workers: u64) -> bool {
  shards > effective_shards(weights, workers)
}
