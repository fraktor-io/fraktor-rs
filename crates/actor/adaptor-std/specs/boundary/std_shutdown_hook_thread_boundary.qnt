// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Clean-room boundary specification of shutdown hook thread assignment
// (`crates/actor/adaptor-std/src/shutdown_hooks/shutdown_hook_registry.rs`,
// #2714, Apache Pekko v2.0.0 `actor/CoordinatedShutdown.scala:380-383, 831-842`):
//   - Every registered hook runs on its own dedicated thread rather than the
//     calling thread (whose TLS may already be destroyed during `atexit`).
//   - The calling thread waits until every started hook completes.
//
// Broken mode (negative control):
//   FirstHookOnCaller: runs the first registered hook on the calling thread,
//                      leaving `ranOnCaller` true.
module std_shutdown_hook_thread_rules {
  type Contract = {
    registered: int,
    triggered: bool,
    ranOnOwnThread: int,
    ranOnCaller: int,
  }

  pure def contractHolds(c: Contract): bool = all {
    c.ranOnCaller == 0,
    c.triggered implies (c.ranOnOwnThread + c.ranOnCaller == c.registered),
  }
}

module std_shutdown_hook_thread_boundary {
  import std_shutdown_hook_thread_rules.*
  type Mode =
    | Fixed
    | FirstHookOnCaller

  type State = {
    mode: Mode,
    registered: int,
    triggered: bool,
    ranOnOwnThread: int,
    ranOnCaller: int,
  }

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      registered: 0,
      triggered: false,
      ranOnOwnThread: 0,
      ranOnCaller: 0,
    }

  action init = initWith(Fixed)

  action initFirstHookOnCaller = initWith(FirstHookOnCaller)

  action addHook: bool = all {
    not(s.triggered),
    s.registered < 3,
    s' = { ...s, registered: s.registered + 1 },
  }

  action runHooks: bool = all {
    not(s.triggered),
    s.registered > 0,
    if (s.mode == FirstHookOnCaller) {
      s' = {
        ...s,
        triggered: true,
        ranOnCaller: 1,
        ranOnOwnThread: s.registered - 1,
      }
    } else {
      s' = {
        ...s,
        triggered: true,
        ranOnCaller: 0,
        ranOnOwnThread: s.registered,
      }
    },
  }

  action idle: bool = s' = s

  action step = any {
    addHook,
    runHooks,
    idle,
  }

  val noHookRunsOnCaller = s.ranOnCaller == 0
  val allRegisteredHooksRun =
    s.triggered implies (s.ranOnOwnThread + s.ranOnCaller == s.registered)
  val contractKept = contractHolds({ registered: s.registered, triggered: s.triggered, ranOnOwnThread: s.ranOnOwnThread, ranOnCaller: s.ranOnCaller })
  val invariant = all {
    contractKept,
    noHookRunsOnCaller,
    allRegisteredHooksRun,
  }

  run singleHookRunsOnOwnThreadTest =
    initWith(Fixed)
      .then(addHook)
      .then(runHooks)
      .expect(s.triggered and s.ranOnOwnThread == 1 and s.ranOnCaller == 0 and invariant)

  run multipleHooksRunOnOwnThreadsTest =
    initWith(Fixed)
      .then(addHook)
      .then(addHook)
      .then(runHooks)
      .expect(s.triggered and s.ranOnOwnThread == 2 and s.ranOnCaller == 0 and invariant)

  run firstHookOnCallerViolatesInvariantTest =
    initWith(FirstHookOnCaller)
      .then(addHook)
      .then(runHooks)
      .expect(s.ranOnCaller == 1 and not(noHookRunsOnCaller) and not(invariant))
}
