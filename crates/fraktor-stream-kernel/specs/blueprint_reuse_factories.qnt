// SPDX-License-Identifier: Apache-2.0
// Clean-room Quint specification of factory invocation timing on reused
// stream blueprints (IO pre_start, unstarted 0 calls, recoverWith switch) (#107).
//
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:61-63
//   - stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2373-2412
module blueprint_reuse_factories {
  type State = {
    ioCreated: bool,
    ioStarted: bool,
    ioDropped: bool,
    ioFactoryCalls: int,
    recCreated: bool,
    recStarted: bool,
    recFailed: bool,
    recSwitched: bool,
    recFactoryCalls: int,
  }

  var st: State

  pure val initial: State = {
    ioCreated: false,
    ioStarted: false,
    ioDropped: false,
    ioFactoryCalls: 0,
    recCreated: false,
    recStarted: false,
    recFailed: false,
    recSwitched: false,
    recFactoryCalls: 0,
  }

  action init: bool = st' = initial

  // InputStreamSourceStage: create_logic does NOT call the resource factory.
  action ioCreate: bool = all {
    not(st.ioCreated),
    st' = { ...st, ioCreated: true },
  }

  // InputStreamSourceStage: pre_start calls the resource factory once.
  action ioPreStart: bool = all {
    st.ioCreated,
    not(st.ioStarted),
    not(st.ioDropped),
    st' = { ...st, ioStarted: true, ioFactoryCalls: st.ioFactoryCalls + 1 },
  }

  // Dropping an unstarted InputStreamSourceStage leaves factory calls at 0.
  action ioDropUnstarted: bool = all {
    st.ioCreated,
    not(st.ioStarted),
    not(st.ioDropped),
    st' = { ...st, ioDropped: true },
  }

  // RecoverWithStage: create_logic and start do NOT call the recovery factory.
  action recCreateAndStart: bool = all {
    not(st.recCreated),
    st' = { ...st, recCreated: true, recStarted: true },
  }

  // Upstream failure triggers recovery switch and invokes the recovery factory once.
  action recUpstreamFailAndSwitch: bool = all {
    st.recStarted,
    not(st.recFailed),
    st' = { ...st, recFailed: true, recSwitched: true, recFactoryCalls: st.recFactoryCalls + 1 },
  }

  action finished: bool = all {
    (st.ioStarted or st.ioDropped),
    st.recSwitched,
    st' = st,
  }

  action step: bool = any {
    ioCreate,
    ioPreStart,
    ioDropUnstarted,
    recCreateAndStart,
    recUpstreamFailAndSwitch,
    finished,
  }

  val ioFactoryOnlyOnPreStart = st.ioFactoryCalls == (if (st.ioStarted) 1 else 0)
  val recoverFactoryOnlyOnSwitch = st.recFactoryCalls == (if (st.recSwitched) 1 else 0)

  val invariant = and {
    ioFactoryOnlyOnPreStart,
    recoverFactoryOnlyOnSwitch,
  }

  run ioFactoryRunsOnPreStartTest =
    init
      .then(ioCreate)
      .then(ioPreStart)
      .expect(and { invariant, st.ioFactoryCalls == 1 })

  run ioUnstartedNeverCallsFactoryTest =
    init
      .then(ioCreate)
      .then(ioDropUnstarted)
      .expect(and { invariant, st.ioFactoryCalls == 0 })

  run recoverFactoryRunsOnSwitchTest =
    init
      .then(recCreateAndStart)
      .then(recUpstreamFailAndSwitch)
      .expect(and { invariant, st.recFactoryCalls == 1 })
}
