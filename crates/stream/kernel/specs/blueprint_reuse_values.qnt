// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room Quint specification of reusable blueprint materialized-value
// evaluation, discarded branch side effects, and cross-run isolation (#107).
//
// Sources (Pekko v2.0.0, commit 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   - stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala:1725-1753
//   - stream/src/main/scala/org/apache/pekko/stream/impl/ActorRefSource.scala:47-71
//
// Rust-specific abnormal transitions:
//   (1) deferred: materialized-value ops run in insertion order during materialize,
//       never at assembly time.
//   (2) Drop: discarded branches still evaluate and drop their output immediately.
//   (3) re-entry: two interleaved materializations of one ClosedGraph use disjoint
//       slot tables and their own MaterializationEnv.
module blueprint_reuse_values {
  type State = {
    // 1. Single-run mat-op sequence (6 steps)
    pc: int,
    s0Full: bool,
    s1Full: bool,
    s2Full: bool,
    doubleTake: bool,
    sideRan: bool,
    downstreamSawSide: bool,
    // 2. Two-run isolation (envs 1 and 2)
    runAStarted: bool,
    runBStarted: bool,
    rootA: int,
    rootB: int,
    regEnvA: int,
    regEnvB: int,
    nextId: int,
  }

  var st: State

  pure val initial: State = {
    pc: 0,
    s0Full: false,
    s1Full: false,
    s2Full: false,
    doubleTake: false,
    sideRan: false,
    downstreamSawSide: false,
    runAStarted: false,
    runBStarted: false,
    rootA: 0,
    rootB: 0,
    regEnvA: 0,
    regEnvB: 0,
    nextId: 1,
  }

  action init: bool = st' = initial

  // Step 0: Create stage 0 -> slot 0
  action createSlot0: bool = all {
    st.pc == 0,
    st' = { ...st, pc: 1, s0Full: true },
  }

  // Step 1: Map slot 0 (side-effecting branch) -> slot 1, consuming slot 0
  action mapSideBranch: bool = all {
    st.pc == 1,
    st' = {
      ...st,
      pc: 2,
      s0Full: false,
      s1Full: true,
      doubleTake: (st.doubleTake or not(st.s0Full)),
      sideRan: true,
    },
  }

  // Step 2: Discard slot 1
  action discardSideBranch: bool = all {
    st.pc == 2,
    st' = {
      ...st,
      pc: 3,
      s1Full: false,
      doubleTake: (st.doubleTake or not(st.s1Full)),
    },
  }

  // Step 3: Create downstream stage -> slot 2 (observes whether side branch already ran)
  action createDownstream: bool = all {
    st.pc == 3,
    st' = {
      ...st,
      pc: 4,
      s2Full: true,
      downstreamSawSide: st.sideRan,
    },
  }

  // Step 4: Take root from slot 2
  action takeRoot: bool = all {
    st.pc == 4,
    st' = {
      ...st,
      pc: 5,
      s2Full: false,
      doubleTake: (st.doubleTake or not(st.s2Full)),
    },
  }

  // Two-run interleaved materialization with distinct MaterializationEnv (1 vs 2)
  action materializeRunA: bool = all {
    not(st.runAStarted),
    st' = {
      ...st,
      runAStarted: true,
      rootA: st.nextId,
      regEnvA: 1,
      nextId: st.nextId + 1,
    },
  }

  action materializeRunB: bool = all {
    not(st.runBStarted),
    st' = {
      ...st,
      runBStarted: true,
      rootB: st.nextId,
      regEnvB: 2,
      nextId: st.nextId + 1,
    },
  }

  // Stutter transition once all steps are done (avoids Apalache deadlock)
  action finished: bool = all {
    st.pc == 5,
    st.runAStarted,
    st.runBStarted,
    st' = st,
  }

  action step: bool = any {
    createSlot0,
    mapSideBranch,
    discardSideBranch,
    createDownstream,
    takeRoot,
    materializeRunA,
    materializeRunB,
    finished,
  }

  // Invariants
  val consumedOnce = not(st.doubleTake)
  val releasedAtEnd = (st.pc == 5) implies (not(st.s0Full) and not(st.s1Full) and not(st.s2Full))
  val discardedBranchRuns = (st.pc >= 4) implies (st.sideRan and st.downstreamSawSide)
  val distinctRoots = (st.runAStarted and st.runBStarted) implies (st.rootA != st.rootB)
  val registeredInOwnEnv = and {
    st.runAStarted implies st.regEnvA == 1,
    st.runBStarted implies st.regEnvB == 2,
  }

  val invariant = and {
    consumedOnce,
    releasedAtEnd,
    discardedBranchRuns,
    distinctRoots,
    registeredInOwnEnv,
  }

  // Positive witness runs
  run discardedBranchTest =
    init
      .then(createSlot0)
      .then(mapSideBranch)
      .then(discardSideBranch)
      .then(createDownstream)
      .then(takeRoot)
      .expect(and { invariant, st.sideRan, st.downstreamSawSide, not(st.s0Full), not(st.s1Full), not(st.s2Full) })

  run runIsolationTest =
    init
      .then(materializeRunA)
      .then(materializeRunB)
      .expect(and { invariant, st.rootA == 1, st.rootB == 2, st.regEnvA == 1, st.regEnvB == 2 })
}
