// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Three arrivals A1, B2, B3 with demand. B2 completes before A1.
module map_async_partitioned {
  var ordered: bool
  var started: List[int]
  var output: List[int]
  var phase: int
  action initWith(o: bool): bool = all {
    ordered' = o, started' = [], output' = [], phase' = 0
  }
  action init = any { initWith(true), initWith(false) }
  action submit = all {
    phase == 0, phase' = 1, ordered' = ordered,
    started' = [1, 2], output' = []
  }
  action finishB = all {
    phase == 1, phase' = 2, ordered' = ordered,
    started' = if (ordered) started else started.append(3),
    output' = if (ordered) [] else [2]
  }
  action finishA = all {
    phase == 2, phase' = 3, ordered' = ordered,
    started' = [1,2,3], output' = if (ordered) [1,2] else [2,1]
  }
  action finishLast = all {
    phase == 3, phase' = 4, ordered' = ordered,
    started' = started, output' = output.append(3)
  }
  action cancel = all {
    phase == 1, phase' = 5, ordered' = ordered, started' = started, output' = output
  }
  // A retained waker after cancellation cannot start queued work, even before Drop.
  action lateWake = all {
    phase == 5, phase' = 6, ordered' = ordered, started' = started, output' = output
  }
  action idle = all {
    phase == 4 or phase == 6, phase' = phase, ordered' = ordered, started' = started, output' = output
  }
  action step = any { submit, finishB, finishA, finishLast, cancel, lateWake, idle }
  val releaseAfterEmission = (started.length() == 3) implies output.indices().exists(i => output[i] == 2)
  val orderedHead = (ordered and output.length() > 0) implies output[0] == 1
  val silentAfterCancel = (phase >= 5) implies output == []
  val invariant = all { releaseAfterEmission, orderedHead, silentAfterCancel }
  action earlyStart = all {
    phase == 1, phase' = 2, ordered' = ordered, started' = [1,2,3], output' = []
  }
  action bypass = all {
    phase == 1, phase' = 2, ordered' = ordered, started' = [1,2,3], output' = [2]
  }
  action emitAfterCancel = all {
    phase == 5, phase' = 6, ordered' = ordered, started' = started, output' = [2]
  }
  run lateTest = initWith(false).then(submit).then(cancel).then(emitAfterCancel).expect(not(silentAfterCancel))
  run orderedTest = initWith(true).then(submit).then(finishB).then(finishA).then(finishLast).expect(invariant)
  run unorderedTest = initWith(false).then(submit).then(finishB).then(finishA).then(finishLast).expect(invariant)
  run cancelTest = initWith(true).then(submit).then(cancel).then(lateWake).expect(invariant)
  run earlyTest = initWith(true).then(submit).then(earlyStart).expect(not(releaseAfterEmission))
  run bypassTest = initWith(true).then(submit).then(bypass).expect(not(orderedHead))
}
