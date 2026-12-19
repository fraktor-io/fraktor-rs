// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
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
  action publish = all {phase==10, phase'=11, opened'=opened, seen'=seen, status'="pending"}
  action recalculate = all {phase==11, phase'=12, opened'=Set(), seen'=Set(), status'="pending"}
  action review = all {phase==12, phase'=13, opened'=Set(1), seen'=Set(1), status'="failure"}
  action recoverSinglePage = all {phase==13, phase'=14, opened'=Set(), seen'=Set(), status'="success"}
  action observe(at: int, outcome: str): bool = all {
    phase == at, phase' = phase + 1, opened' = Set(), seen' = Set(), status' = outcome
  }
  action partial = observe(14, "pending")
  action throttled = observe(15, "pending")
  action serverFailure = observe(16, "pending")
  action secondary = observe(17, "pending")
  action disconnected = observe(18, "pending")
  action timeout = observe(19, "pending")
  action fourthChange = observe(20, "pending")
  action forbidden = observe(21, "error")
  action recovered = observe(22, "success")
  // Revisit the same SHA in arbitrary order. Only a complete clear read removes a blocker.
  action reconsider(nextPhase: int): bool = all {
    phase >= 23, phase' = nextPhase, opened' = opened, seen' = seen,
    status' = if (opened == Set()) "pending" else "failure"
  }
  action retryUnknown = reconsider(24)
  action retryLimited = reconsider(25)
  action newBlocker = all {
    phase >= 23, phase' = 26, opened' = Set(1), seen' = Set(1), status' = "failure"
  }
  action resolve = all {
    phase >= 23, phase' = 27, opened' = Set(), seen' = Set(), status' = "success"
  }
  action step = any {
    front,reopenFirst,closeLast,back,reopenLast,closeFirst,publish,recalculate,review,recoverSinglePage,
    partial,throttled,serverFailure,secondary,disconnected,timeout,fourthChange,forbidden,recovered,
    retryUnknown,retryLimited,newBlocker,resolve
  }
  val safe = all {
    status == "success" implies (opened == Set() and phase.in(Set(14,23,27))),
    (phase >= 15 and phase <= 21) implies status == "pending",
    (status == "error") == (phase == 22),
    phase.in(Set(23,27)) implies status == "success",
    phase >= 24 implies ((opened != Set()) == (status == "failure")),
    phase.in(Set(24,25)) implies status.in(Set("failure", "pending")),
    phase == 11 implies status == "pending",
    phase == 12 implies (status == "pending" and opened == Set()),
    phase == 13 implies (status == "failure" and seen != Set())
  }
  run alternatingTest = init.then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),reopenLast}).then(closeFirst)
    .then(front).then(reopenFirst).then(closeLast).then(back)
    .then(all {assert(seen==Set() and opened==Set(1)),publish})
    .then(all {assert(status=="pending"),recalculate})
    .then(all {assert(status=="pending"),review})
    .then(all {assert(status=="failure"),recoverSinglePage})
    .then(all {assert(status=="success"),partial})
    .then(all {assert(safe), throttled}).then(all {assert(safe), serverFailure})
    .then(all {assert(safe), secondary}).then(all {assert(safe), disconnected})
    .then(all {assert(safe), timeout}).then(all {assert(safe), fourthChange})
    .then(all {assert(safe), forbidden}).then(all {assert(safe), recovered})
    .then(all {assert(safe),newBlocker}).then(retryLimited).then(retryUnknown)
    .then(all {assert(status=="failure"),resolve}).then(retryUnknown).then(retryUnknown)
    .then(all {assert(status=="pending"),init})
}
