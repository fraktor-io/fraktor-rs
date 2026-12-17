// SPDX-License-Identifier: Apache-2.0
module pr_readiness {
  var phase: int
  var opened: Set[int]
  var seen: Set[int]
  var status: str
  action init = all {phase'=0, opened'=Set(101), seen'=Set(), status'="unpublished"}
  action front = all {
    phase.in(Set(0,6)), phase'=phase+1, opened'=opened,
    seen'=opened.intersect(1.to(100)), status'="unpublished"
  }
  action reopenFirst = all {
    phase.in(Set(1,7)), phase'=phase+1, opened'=opened.union(Set(1)), seen'=seen, status'="unpublished"
  }
  action closeLast = all {
    phase.in(Set(2,8)), phase'=phase+1, opened'=opened.exclude(Set(101)), seen'=seen, status'="unpublished"
  }
  action back = all {
    phase.in(Set(3,9)), phase'=phase+1, opened'=opened,
    seen'=seen.union(opened.intersect(Set(101))), status'="unpublished"
  }
  action reopenLast = all {phase==4, phase'=5, opened'=opened.union(Set(101)), seen'=seen, status'="unpublished"}
  action closeFirst = all {phase==5, phase'=6, opened'=opened.exclude(Set(1)), seen'=seen, status'="unpublished"}
  action publish = all {phase==10, phase'=11, opened'=opened, seen'=seen, status'="error"}
  action recalculate = all {phase==11, phase'=12, opened'=Set(), seen'=Set(), status'="pending"}
  action review = all {phase==12, phase'=13, opened'=Set(1), seen'=Set(1), status'="failure"}
  action recoverSinglePage = all {phase==13, phase'=14, opened'=Set(), seen'=Set(), status'="success"}
  action step = any {front,reopenFirst,closeLast,back,reopenLast,closeFirst,publish,recalculate,review,recoverSinglePage}
  val safe = all {
    status == "success" implies (opened == Set() and phase == 14),
    phase == 11 implies status == "error",
    phase == 12 implies (status == "pending" and opened == Set()),
    phase == 13 implies (status == "failure" and seen != Set())
  }
  run alternatingTest = init.then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),reopenLast}).then(closeFirst)
    .then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),publish})
    .then(all {assert(status=="error"),recalculate})
    .then(all {assert(status=="pending"),review})
    .then(all {assert(status=="failure"),recoverSinglePage})
    .then(all {assert(status=="success"),init})
}
