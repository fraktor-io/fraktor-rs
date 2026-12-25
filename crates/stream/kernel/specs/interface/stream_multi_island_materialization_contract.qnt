// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Quint specification of multi-island actor hosting in StreamMaterializer::materialize_graph (#888).
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - PhasedFusingActorMaterializer.scala:475-596,795-875; ActorGraphInterpreter.scala:944-1082
module stream_multi_island_materialization {
  pure val MAX_DELIVERED = 3

  type State = {
    badSecondDispatcher: bool,
    materialized: bool,
    matFailed: bool,
    retainedIslands: int,
    i0Timers: int,
    i1Timers: int,
    i0Stopped: bool,
    i1Stopped: bool,
    i1TimerFired: bool,
    delivered: int,
  }

  var st: State

  pure val initial: State = {
    badSecondDispatcher: false,
    materialized: false,
    matFailed: false,
    retainedIslands: 0,
    i0Timers: 0,
    i1Timers: 0,
    i0Stopped: false,
    i1Stopped: false,
    i1TimerFired: false,
    delivered: 0,
  }

  action init: bool = st' = initial

  action configureBadSecondDispatcher: bool = all {
    not(st.materialized),
    not(st.matFailed),
    not(st.badSecondDispatcher),
    st' = { ...st, badSecondDispatcher: true },
  }

  action materializeGraphOk: bool = all {
    not(st.materialized),
    not(st.matFailed),
    not(st.badSecondDispatcher),
    st' = {
      ...st,
      materialized: true,
      retainedIslands: 2,
      i0Timers: 1,
      i1Timers: 1,
    },
  }

  action materializeGraphFailRollback: bool = all {
    not(st.materialized),
    not(st.matFailed),
    st.badSecondDispatcher,
    st' = {
      ...st,
      matFailed: true,
      retainedIslands: 0,
      i0Timers: 0,
      i1Timers: 0,
      i0Stopped: true,
      i1Stopped: true,
    },
  }

  action pushCrossIslandElement: bool = all {
    st.materialized,
    not(st.i0Stopped),
    not(st.i1Stopped),
    st.delivered < MAX_DELIVERED,
    st' = { ...st, delivered: st.delivered + 1 },
  }

  action stopIsland0: bool = all {
    st.materialized,
    not(st.i0Stopped),
    st' = {
      ...st,
      i0Stopped: true,
      i0Timers: 0,
      retainedIslands: st.retainedIslands - 1,
    },
  }

  action fireIsland1Timer: bool = all {
    st.materialized,
    st.i0Stopped,
    not(st.i1Stopped),
    st.i1Timers > 0,
    st' = {
      ...st,
      i1Timers: st.i1Timers - 1,
      i1TimerFired: true,
    },
  }

  action stopIsland1: bool = all {
    st.materialized,
    not(st.i1Stopped),
    st' = {
      ...st,
      i1Stopped: true,
      i1Timers: 0,
      retainedIslands: st.retainedIslands - 1,
    },
  }

  action finished: bool = all {
    st.matFailed or (st.materialized and st.i0Stopped and st.i1Stopped),
    st' = st,
  }

  action step: bool = any {
    configureBadSecondDispatcher,
    materializeGraphOk,
    materializeGraphFailRollback,
    pushCrossIslandElement,
    stopIsland0,
    fireIsland1Timer,
    stopIsland1,
    finished,
  }

  val rollbackLeavesZeroRetainedAndTimers: bool =
    st.matFailed implies (
      not(st.materialized)
      and st.retainedIslands == 0
      and st.i0Timers == 0
      and st.i1Timers == 0
      and st.i0Stopped
      and st.i1Stopped
    )

  val stoppedIslandClearsOwnTimers: bool =
    (st.i0Stopped implies st.i0Timers == 0)
    and (st.i1Stopped implies st.i1Timers == 0)

  val siblingTimerPreservedAcrossIsland0Stop: bool =
    (st.materialized and st.i0Stopped and not(st.i1Stopped) and not(st.i1TimerFired))
      implies st.i1Timers == 1

  val retainedCountMatchesLiveIslands: bool =
    if (st.materialized)
      st.retainedIslands == (if (st.i0Stopped) 0 else 1) + (if (st.i1Stopped) 0 else 1)
    else
      st.retainedIslands == 0

  val invariant: bool = all {
    rollbackLeavesZeroRetainedAndTimers,
    stoppedIslandClearsOwnTimers,
    siblingTimerPreservedAcrossIsland0Stop,
    retainedCountMatchesLiveIslands,
    st.delivered >= 0,
    st.delivered <= MAX_DELIVERED,
  }

  run multiIslandTransferAndIsolatedTimersTest =
    init
      .then(materializeGraphOk)
      .then(pushCrossIslandElement)
      .then(stopIsland0)
      .then(fireIsland1Timer)
      .then(stopIsland1)
      .expect(
        st.delivered == 1
        and st.i1TimerFired
        and st.i0Stopped
        and st.i1Stopped
        and st.retainedIslands == 0
        and invariant
      )

  run partialSpawnFailureRollsBackTest =
    init
      .then(configureBadSecondDispatcher)
      .then(materializeGraphFailRollback)
      .expect(
        st.matFailed
        and not(st.materialized)
        and st.i0Stopped
        and st.retainedIslands == 0
        and st.i0Timers == 0
        and st.i1Timers == 0
        and invariant
      )

  run multiElementThenShutdownBothIslandsTest =
    init
      .then(materializeGraphOk)
      .then(pushCrossIslandElement)
      .then(pushCrossIslandElement)
      .then(stopIsland0)
      .then(fireIsland1Timer)
      .then(stopIsland1)
      .expect(
        st.delivered == 2
        and st.i1TimerFired
        and st.retainedIslands == 0
        and invariant
      )
}
