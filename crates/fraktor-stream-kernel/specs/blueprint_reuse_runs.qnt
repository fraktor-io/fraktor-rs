// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of per-run stage state isolation, shared user
// function capture, and SharedKillSwitch lifecycle across reused blueprints (#107).
//
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - stream-tests/.../scaladsl/FlowThrottleSpec.scala:73-79
//   - stream-tests/.../scaladsl/GraphMatValueSpec.scala:277-279
//   - stream/src/main/scala/org/apache/pekko/stream/KillSwitch.scala:257-317
module blueprint_reuse_runs {
  type State = {
    // 1. Two independent runs of one ThrottleStage (burst = 1)
    run0Done: bool,
    run1Done: bool,
    out0: int,
    out1: int,
    // 2. Shared user function counter across two runs of one MapStage
    fnCalls: int,
    val0: int,
    val1: int,
    // 3. SharedKillSwitch: unstarted vs started registration
    unstartedAlive: bool,
    startedAlive: bool,
    registered: int,
    switchStopped: bool,
  }

  var st: State

  pure val initial: State = {
    run0Done: false,
    run1Done: false,
    out0: 0,
    out1: 0,
    fnCalls: 0,
    val0: 0,
    val1: 0,
    unstartedAlive: false,
    startedAlive: false,
    registered: 0,
    switchStopped: false,
  }

  action init: bool = st' = initial

  action throttleRun0Emit: bool = all {
    not(st.run0Done),
    st' = { ...st, run0Done: true, out0: 1 },
  }

  action throttleRun1Emit: bool = all {
    st.run0Done,
    not(st.run1Done),
    st' = { ...st, run1Done: true, out1: 1 },
  }

  action sharedFnRun0: bool = all {
    st.val0 == 0,
    st' = { ...st, fnCalls: st.fnCalls + 1, val0: st.fnCalls + 1 },
  }

  action sharedFnRun1: bool = all {
    st.val0 > 0,
    st.val1 == 0,
    st' = { ...st, fnCalls: st.fnCalls + 1, val1: st.fnCalls + 1 },
  }

  action createUnstartedKillSwitch: bool = all {
    not(st.unstartedAlive),
    not(st.switchStopped),
    st' = { ...st, unstartedAlive: true, registered: st.registered },
  }

  action dropUnstartedKillSwitch: bool = all {
    st.unstartedAlive,
    st' = { ...st, unstartedAlive: false },
  }

  action startKillSwitch: bool = all {
    not(st.startedAlive),
    not(st.switchStopped),
    st' = { ...st, startedAlive: true, registered: st.registered + 1 },
  }

  action stopKillSwitch: bool = all {
    st.startedAlive,
    not(st.switchStopped),
    st' = { ...st, startedAlive: false, registered: st.registered - 1, switchStopped: true },
  }

  action finished: bool = all {
    st.run0Done,
    st.run1Done,
    st.val1 > 0,
    st.switchStopped,
    not(st.unstartedAlive),
    st' = st,
  }

  action step: bool = any {
    throttleRun0Emit,
    throttleRun1Emit,
    sharedFnRun0,
    sharedFnRun1,
    createUnstartedKillSwitch,
    dropUnstartedKillSwitch,
    startKillSwitch,
    stopKillSwitch,
    finished,
  }

  val independentThrottleRuns = (st.run0Done and st.run1Done) implies (st.out0 == 1 and st.out1 == 1)
  val sharedUserFnMonotonic = (st.val0 > 0 and st.val1 > 0) implies st.val1 == st.val0 + 1
  val registeredMatchesStarted = st.registered == (if (st.startedAlive) 1 else 0)

  val invariant = and {
    independentThrottleRuns,
    sharedUserFnMonotonic,
    registeredMatchesStarted,
  }

  run twoThrottleRunsIndependentTest =
    init
      .then(throttleRun0Emit)
      .then(throttleRun1Emit)
      .expect(and { invariant, st.out0 == 1, st.out1 == 1 })

  run sharedUserFnCountsAcrossRunsTest =
    init
      .then(sharedFnRun0)
      .then(sharedFnRun1)
      .expect(and { invariant, st.val0 == 1, st.val1 == 2, st.fnCalls == 2 })

  run sharedKillSwitchUnstartedAndStartedTest =
    init
      .then(createUnstartedKillSwitch)
      .then(dropUnstartedKillSwitch)
      .then(startKillSwitch)
      .then(stopKillSwitch)
      .expect(and { invariant, st.registered == 0, st.switchStopped })
}
