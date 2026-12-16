// SPDX-License-Identifier: Apache-2.0
module pr_readiness {
  var phase: int
  var opened: Set[int]
  var seen: Set[int]
  var green: bool
  action init = all {phase'=0, opened'=Set(101), seen'=Set(), green'=false}
  action front = all {
    phase.in(Set(0,6)), phase'=phase+1, opened'=opened,
    seen'=opened.intersect(1.to(100)), green'=false
  }
  action reopenFirst = all {
    phase.in(Set(1,7)), phase'=phase+1, opened'=opened.union(Set(1)), seen'=seen, green'=false
  }
  action closeLast = all {
    phase.in(Set(2,8)), phase'=phase+1, opened'=opened.exclude(Set(101)), seen'=seen, green'=false
  }
  action back = all {
    phase.in(Set(3,9)), phase'=phase+1, opened'=opened,
    seen'=seen.union(opened.intersect(Set(101))), green'=false
  }
  action reopenLast = all {phase==4, phase'=5, opened'=opened.union(Set(101)), seen'=seen, green'=false}
  action closeFirst = all {phase==5, phase'=6, opened'=opened.exclude(Set(1)), seen'=seen, green'=false}
  action publish = all {phase==10, phase'=11, opened'=opened, seen'=seen, green'=false}
  action recoverSinglePage = all {phase==11, phase'=12, opened'=Set(), seen'=Set(), green'=true}
  action step = any {front,reopenFirst,closeLast,back,reopenLast,closeFirst,publish,recoverSinglePage}
  val safe = green implies opened == Set()
  run alternatingTest = init.then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),reopenLast}).then(closeFirst)
    .then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),publish})
    .then(all {assert(not(green)),recoverSinglePage}).then(all {assert(green),init})
}
