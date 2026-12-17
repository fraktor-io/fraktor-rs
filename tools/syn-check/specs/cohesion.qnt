// A directory with one responsibility group. A zero cap means no lock.
module cohesion {
  type Layout = { leaves: int, grouped: int, cap: int, broken: bool }
  var layout: Layout
  var verdict: str

  pure def classify(d: Layout): str =
    if (d.broken) "error"
    else if (d.cap == 0 and d.leaves > 20) "flat"
    else if (d.cap > 0 and d.leaves <= 20) "stale"
    else if (d.cap > 0 and d.leaves > d.cap) "growth"
    else if (d.cap > 0 and d.leaves < d.cap) "tighten"
    else if (d.grouped >= 6) "prefix"
    else "clean"

  action observe(d: Layout): bool = all { layout' = d, verdict' = classify(d) }
  action init = observe({ leaves: 22, grouped: 5, cap: 22, broken: false })
  action grow = observe(layout.with("leaves", layout.leaves + 1))
  action extract = observe(layout.with("leaves", layout.leaves - 1))
  action tighten = all {
    layout.leaves > 20, layout.leaves < layout.cap,
    observe(layout.with("cap", layout.leaves))
  }
  action removeLock = all { layout.leaves <= 20, observe(layout.with("cap", 0)) }
  action cluster = observe(layout.with("grouped", 6))
  action splitGroup = observe(layout.with("grouped", 4))
  action corrupt = observe(layout.with("broken", true))
  action step = any {
    all { layout.leaves < 23, grow },
    all { layout.leaves > 19, extract },
    tighten, removeLock, cluster, splitGroup, corrupt,
    observe(layout.with("broken", false))
  }
  val invariant = all {
    (verdict == "clean") == (not(layout.broken) and layout.grouped < 6 and
      ((layout.leaves <= 20 and layout.cap == 0) or (layout.leaves > 20 and layout.cap == layout.leaves))),
    (verdict == "error") == layout.broken,
    layout.cap <= 22,
    layout.grouped <= layout.leaves
  }

  run reductionTest = init.then(extract).then(tighten).then(extract)
    .then(all { verdict == "stale", removeLock }).then(grow).expect(verdict == "flat")
  run growthTest = init.then(grow).expect(verdict == "growth")
  run prefixTest = init.then(cluster).then(all { verdict == "prefix", splitGroup }).expect(verdict == "clean")
  run brokenTest = init.then(corrupt).expect(verdict == "error")
}
