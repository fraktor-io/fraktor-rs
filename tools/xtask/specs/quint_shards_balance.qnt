// spec-kind: boundary
// The balance of a split by measured weights (#1065), the model of
// tools/quint-shards-domain/src/domain/shard_balance.rs and its report,
// `xtask quint-shards`. A run sets the shards, workers per shard and budget,
// then measures items one by one or changes the shard count; after each
// step the report is what the CLI prints for the weights so far.
// An outlier is an item that alone exceeds the budget. The floor of a split
// is the heaviest item or the balanced share (the total over every worker of
// every shard, rounded up), whichever is larger. `kEff` is the fewest shards
// whose floor is the heaviest item, so a split with more shards is
// over-sharded: the extra shards cannot lower the floor.
// The report keeps the total and the heaviest item as it measures, and the
// invariants check them against the weights. Measuring stops at MAX_TOTAL, so
// a rounded-up quotient is the count of the multiples below it, which
// Apalache checks without dividing. The weights stay far below the u64 cap of
// the Rust; tools/lean/tooling/QuintShards/Balance.lean covers the cap.
// quint_shards_balance_small is what Apalache checks; quint_shards_balance_runs
// holds the fixed runs that the MBT replay reads.
module quint_shards_balance {
  const WEIGHTS: Set[int]
  const SHARD_COUNTS: Set[int]
  const WORKER_COUNTS: Set[int]
  const BUDGETS: Set[int]
  const MAX_TOTAL: int

  type Report = {
    total: int,
    wMax: int,
    share: int,
    floor: int,
    kEff: int,
    overSharded: bool,
    outliers: Set[int],
  }

  // `n / d` rounded up for 0 <= n <= MAX_TOTAL; a divisor of 0 counts as 1.
  pure def ceilDiv(n: int, d: int): int =
    if (d == 0) n else 1.to(MAX_TOTAL).filter(q => (q - 1) * d < n).size()

  pure def floorOf(wMax: int, share: int): int = if (wMax > share) wMax else share

  pure def kEffOf(total: int, wMax: int, w: int): int =
    if (wMax == 0) 1
    else if (ceilDiv(total, wMax * w) == 0) 1
    else ceilDiv(total, wMax * w)

  pure def reportOf(ws: List[int], total: int, wMax: int, k: int, w: int, b: int): Report = {
    total: total,
    wMax: wMax,
    share: ceilDiv(total, k * w),
    floor: floorOf(wMax, ceilDiv(total, k * w)),
    kEff: kEffOf(total, wMax, w),
    overSharded: k > kEffOf(total, wMax, w),
    outliers: ws.indices().filter(i => ws[i] > b),
  }

  var weights: List[int]
  var shards: int
  var workers: int
  var budget: int
  var report: Report

  action configure(k: int, w: int, b: int): bool = all {
    weights' = [],
    shards' = k,
    workers' = w,
    budget' = b,
    report' = reportOf([], 0, 0, k, w, b),
  }

  action measure(x: int): bool = all {
    report.total + x <= MAX_TOTAL,
    val ws = weights.append(x)
    val wMax = if (x > report.wMax) x else report.wMax
    all {
      weights' = ws,
      shards' = shards,
      workers' = workers,
      budget' = budget,
      report' = reportOf(ws, report.total + x, wMax, shards, workers, budget),
    },
  }

  action reshard(k: int): bool = all {
    weights' = weights,
    shards' = k,
    workers' = workers,
    budget' = budget,
    report' = reportOf(weights, report.total, report.wMax, k, workers, budget),
  }

  action init = {
    nondet k = SHARD_COUNTS.oneOf()
    nondet w = WORKER_COUNTS.oneOf()
    nondet b = BUDGETS.oneOf()
    configure(k, w, b)
  }

  action step = any {
    nondet x = WEIGHTS.oneOf()
    measure(x),
    nondet k = SHARD_COUNTS.oneOf()
    reshard(k),
  }

  // The total and the heaviest item are those of the weights.
  val totals = and {
    report.total == weights.foldl(0, (acc, w) => acc + w),
    weights.indices().forall(i => report.wMax >= weights[i]),
    report.wMax == 0 or weights.indices().exists(i => weights[i] == report.wMax),
  }

  // Exactly the items above the budget are outliers.
  val outliersExact = weights.indices().forall(i => report.outliers.contains(i) iff weights[i] > budget)

  // No split finishes before its heaviest item or its balanced share, and the
  // share is the least that covers the total.
  val floorBounds = and {
    report.floor >= report.wMax,
    report.floor >= report.share,
    report.share * shards * workers >= report.total,
    report.share == 0 or (report.share - 1) * shards * workers < report.total,
  }

  // kEff is at least 1 and never exceeds the items.
  val kEffInRange = report.kEff >= 1 and report.kEff <= (if (weights.length() > 0) weights.length() else 1)

  // At kEff shards the balanced share is down to the heaviest item.
  val settlesAtKEff = report.wMax > 0 implies report.kEff * workers * report.wMax >= report.total

  // One shard fewer than kEff leaves the balanced share above the heaviest item.
  val kEffIsMinimal = report.kEff > 1 implies (report.kEff - 1) * workers * report.wMax < report.total

  // Over-sharded exactly past kEff, and then the floor is the heaviest item.
  val overShardedExact = and {
    report.overSharded iff shards > report.kEff,
    report.overSharded implies report.floor == report.wMax,
  }

  val invariant = and {
    totals,
    outliersExact,
    floorBounds,
    kEffInRange,
    settlesAtKEff,
    kEffIsMinimal,
    overShardedExact,
  }
}

module quint_shards_balance_small {
  import quint_shards_balance(
    WEIGHTS = Set(0, 1, 3),
    SHARD_COUNTS = 1.to(3),
    WORKER_COUNTS = 1.to(2),
    BUDGETS = Set(0, 2),
    MAX_TOTAL = 6
  ).*
}

module quint_shards_balance_runs {
  import quint_shards_balance(
    WEIGHTS = Set(0, 1, 2, 3, 5, 8),
    SHARD_COUNTS = 1.to(4),
    WORKER_COUNTS = 1.to(3),
    BUDGETS = Set(0, 2, 4),
    MAX_TOTAL = 40
  ).*

  // fsm_timing.qnt in miniature: one item dominates, so the third shard adds nothing.
  run outlierTest =
    configure(3, 1, 4)
      .then(measure(8))
      .then(measure(1))
      .then(measure(2))
      .then(measure(1))
      .expect(report.outliers == Set(0) and report.kEff == 2 and report.overSharded)

  // A balanced load: no outlier, and every shard lowers the floor.
  run balancedTest =
    configure(2, 2, 4)
      .then(measure(3))
      .then(measure(3))
      .then(measure(3))
      .then(measure(3))
      .then(measure(2))
      .expect(report.outliers == Set() and report.kEff == 3 and not(report.overSharded))

  // Workers per shard lower kEff; down to kEff shards the floor stays, one fewer raises it.
  run workersTest =
    configure(4, 2, 2)
      .then(measure(5))
      .then(measure(5))
      .then(measure(3))
      .then(reshard(2))
      .then(reshard(1))
      .expect(report.kEff == 2 and report.floor == 7 and not(report.overSharded))

  // Only zero weights: one shard is enough, and no item exceeds a zero budget.
  run emptyTest =
    configure(2, 3, 0)
      .then(measure(0))
      .then(measure(0))
      .expect(report.kEff == 1 and report.overSharded and report.outliers == Set())
}
