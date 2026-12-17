// A zero cap denotes an unlocked metric.
module cohesion {
  type Layout = { leaves: int, grouped: int, cap: int, prefixCap: int, broken: bool }
  var layout: Layout
  var verdict: { flat: str, prefix: str }
  var event: str

  pure def judge(n: int, limit: int, cap: int): str =
    if (cap == 0) (if (n > limit) "overflow" else "clean")
    else if (n <= limit) "stale"
    else if (n > cap) "growth"
    else if (n < cap) "tighten"
    else "clean"

  action observe(name: str, d: Layout): bool = all {
    layout' = d, event' = name,
    verdict' = if (d.broken) { flat: "error", prefix: "error" }
      else { flat: judge(d.leaves, 20, d.cap), prefix: judge(d.grouped, 5, d.prefixCap) }
  }
  action unlocked = observe("init", { leaves: 22, grouped: 5, cap: 22, prefixCap: 0, broken: false })
  action grow = observe("grow", layout.with("leaves", layout.leaves + 1))
  action extract = observe("extract", layout.with("leaves", layout.leaves - 1))
  action tighten = all { layout.leaves > 20, layout.leaves < layout.cap,
    observe("tighten", layout.with("cap", layout.leaves)) }
  action removeLock = all { layout.leaves <= 20, observe("remove", layout.with("cap", 0)) }
  action cluster = observe("cluster", layout.with("grouped", 6))
  action splitGroup = observe("split", layout.with("grouped", 4))
  action corrupt = observe("corrupt", layout.with("broken", true))
  action locked = observe("locked", { leaves: 22, grouped: 7, cap: 22, prefixCap: 7, broken: false })
  action expand = observe("expand", layout.with("grouped", 8))
  action lower = all { layout.grouped > 5, layout.grouped < layout.prefixCap,
    observe("lower", layout.with("prefixCap", layout.grouped)) }
  action dropPrefix = all { layout.grouped <= 5, observe("drop", layout.with("prefixCap", 0)) }
  action init = any { unlocked, locked }
  action step = any {
    all { layout.leaves < 23, grow }, all { layout.leaves > 19, extract },
    tighten, removeLock, cluster, splitGroup, corrupt, expand, lower, dropPrefix,
    observe("repair", layout.with("broken", false))
  }
  pure def valid(n: int, limit: int, cap: int): bool =
    if (n <= limit) cap == 0 else cap == n
  val invariant = all {
    (verdict.flat == "clean") == (not(layout.broken) and valid(layout.leaves,20,layout.cap)),
    (verdict.prefix == "clean") == (not(layout.broken) and valid(layout.grouped,5,layout.prefixCap)),
    (verdict.flat == "error" and verdict.prefix == "error") == layout.broken,
    layout.cap <= 22, layout.prefixCap <= 7, layout.grouped <= layout.leaves
  }
  run reductionTest = unlocked.then(extract).then(tighten).then(extract)
    .then(all { verdict.flat == "stale", removeLock }).then(grow).expect(verdict.flat == "overflow")
  run growthTest = unlocked.then(grow).expect(verdict.flat == "growth")
  run prefixTest = unlocked.then(cluster).then(all { verdict.prefix == "overflow", splitGroup }).expect(verdict.prefix == "clean")
  run brokenTest = unlocked.then(corrupt).expect(verdict.flat == "error")
  run simultaneousTest = unlocked.then(cluster).then(extract).expect(verdict.flat == "tighten" and verdict.prefix == "overflow")
  run lockedTest = locked.then(expand).then(cluster).then(lower).then(splitGroup).then(dropPrefix).expect(verdict.prefix == "clean")
}
