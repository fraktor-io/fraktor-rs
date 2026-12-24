// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// event_stream_init: concurrent single-winner initialization of the EventStream
// unsubscriber (Issue #462, Pekko EventStream.scala:104-136).
//
// This models the two-step lock separation between installing the unsubscriber
// under `StreamSetup` (`t_inst`) and reading `bus.subscribers()` after releasing
// the `setup` guard (`t_snap`), interleaved with concurrent `subscribe` calls
// (`t_add` -> `t_reg`) and guarded by `boundary.is_none()` (`hasBoundary`).
//
// (c) Correspondence with production code (`crates/actor/kernel/src/kernel/event/event_stream.rs`):
//
//   State variable        | Production state
//   ----------------------+---------------------------------------------------------
//   hasBoundary           | `EventStream.boundary.is_some()` (fixed in `EventStream::new`)
//   debug                 | `EventStream.debug` (fixed in `EventStream::new`)
//   slot                  | `StreamSetup.unsubscriber` (`0` = `None`, `t` = `Some(u_t)`)
//   busSubs               | `EventStreamBus` subscriber set (`bus.subscribers()`)
//   callerState[t]        | Progress of caller `t` inside `EventStream::init_unsubscriber(u_t)`
//   subState[c]           | Progress of caller `c` inside `EventStream::subscribe(s, class)`
//   winners               | Callers whose `init_unsubscriber` returned `true`
//   initDebugs            | `Debug("EventStream", 0, "initialized unsubscriber to: ...")`
//   loserDebugs           | `Debug("EventStream", 0, "not using unsubscriber ..., because already initialized with ...")`
//   registeredBy[u]       | Subscribers for which `Register` was sent to `u`'s mailbox via `tell`
//   registeredFromInit[u] | Subscribers sent `Register` from `register_initial_subscribers(u, subscribers)`
//
//   Action                       | Production code step
//   -----------------------------+---------------------------------------------------------
//   initNoBoundary(t)            | `init_unsubscriber`: `if self.boundary.is_none() { return false; }`
//   initInstall(t)               | `install_unsubscriber_once`: under `self.setup.lock()`, observe `None` and store `Some(u_t)`, then drop guard (`t_inst`)
//   initSnapshotAndRegister(t)   | `install_unsubscriber_once` (`self.bus.subscribers()`, `t_snap`) + winner `Debug` + `register_initial_subscribers` + return `true`
//   initReject(t)                | `install_unsubscriber_once`: under `self.setup.lock()`, observe `Some(present)` -> `Err(present)`, loser `Debug`, return `false`
//   subscribeAdd(c, s)           | `subscribe`: `self.bus.subscribe(Some(s), class)` (`t_add`)
//   subscribeRegister(c)         | `subscribe`: `self.register_with_unsubscriber(&s)` reading `setup.lock().unsubscriber` (`t_reg`)
//
// (a) Negative controls (broken variants proven to violate `invariant` in `*Test` runs
//     and via `quint run --step=... --invariant=invariant`):
//   (i)   Check/store split (`bugCheckEmpty` / `bugStoreAfterCheck`, `stepBugCheckStoreSplit`):
//         breaks `atMostOneWinner`, `atMostOneInitDebug`, and `onlyWinnerRegisters`.
//   (ii)  Reverse order `t_snap < t_inst` (`bugSnapshotBeforeInstall` / `bugInstallFromSnapshot`,
//         `stepBugReverseSnapshot`): breaks `noLostRegistration`.
//   (iii) Installing before checking `hasBoundary` (`bugInstallBeforeBoundaryCheck`,
//         `stepBugNoBoundaryGuard`): breaks `noInstallWithoutBoundary`.
//   (iv)  Winner publishing init Debug when `debug == false`
//         (`bugInitEmitsDebugWhenDisabled`, `stepBugInitDebugWhenDisabled`):
//         breaks `noDebugWhenDisabled`.
//   (v)   Loser publishing reject Debug when `debug == false`
//         (`bugRejectEmitsDebugWhenDisabled`, `stepBugRejectDebugWhenDisabled`):
//         breaks `noDebugWhenDisabled`.
//
// (b) Reachability witnesses (`val saw*`):
//   Every normal action (`initNoBoundary`, `initInstall`, `initSnapshotAndRegister`,
//   `initReject`, `subscribeAdd`, `subscribeRegister`) plus key interleavings
//   (`sawOverlapSubscribeBetweenInstallAndSnapshot`, `sawRejectDuringInstallWindow`,
//   `sawQuiescentWithWinnerAndLoser`) are checked with `quint run --witnesses`.
//
// (d) Bounds and what this model does not cover:
//   - Bounds: 3 concurrent `init_unsubscriber` callers (`INIT_CALLERS = {1, 2, 3}`),
//     2 concurrent `subscribe` calls (`SUB_CALLERS = {1, 2}`), 2 subscribers
//     (`SUBSCRIBERS = {1, 2}`), `max-steps = 20`, `max-samples = 10000`.
//   - Out of scope: `spin::Mutex` starvation/fairness, `Executor::lend` concurrent
//     borrows during `start_unsubscriber`, and post-registration
//     delivery/unsubscribe/stop lifecycles (covered by
//     `event_stream_unsubscriber.qnt`).
module event_stream_init {
  import event_stream_unsubscriber_rules as contract from "../../../bundle/specs/interface/event_stream_unsubscriber_contract"

  type CallerState =
    | Idle
    | CheckedEmpty
    | Snapshotted(Set[int])
    | Installed
    | Won
    | Lost
    | RejectedNoBoundary

  type SubState =
    | SubIdle
    | SubAdded(int)
    | SubDone

  type LoserDebug = { mine: int, present: int }

  pure val INIT_CALLERS = Set(1, 2, 3)
  pure val SUB_CALLERS = Set(1, 2)
  pure val SUBSCRIBERS = Set(1, 2)

  var hasBoundary: bool
  var debug: bool
  // 0 means None; t in INIT_CALLERS means Some(u_t).
  var slot: int
  var busSubs: Set[int]
  var callerState: int -> CallerState
  var subState: int -> SubState
  var winners: Set[int]
  var initDebugs: List[int]
  var loserDebugs: List[LoserDebug]
  var registeredBy: int -> Set[int]
  var registeredFromInit: int -> Set[int]
  var seen: contract::Contract
  var lastAction: str

  pure def track(
    c: contract::Contract,
    boundary: bool,
    curSlot: int,
    curWinners: Set[int],
  ): contract::Contract =
    contract::observe(c, curWinners.size() <= 1, false, false, not(boundary) and curSlot != 0)

  action initWith(boundary: bool, debugEnabled: bool): bool = all {
    hasBoundary' = boundary,
    debug' = debugEnabled,
    slot' = 0,
    busSubs' = Set(),
    callerState' = INIT_CALLERS.mapBy(_ => Idle),
    subState' = SUB_CALLERS.mapBy(_ => SubIdle),
    winners' = Set(),
    initDebugs' = List(),
    loserDebugs' = List(),
    registeredBy' = INIT_CALLERS.mapBy(_ => Set()),
    registeredFromInit' = INIT_CALLERS.mapBy(_ => Set()),
    seen' = contract::fresh,
    lastAction' = "init",
  }

  action init = {
    nondet b = Set(true, false).oneOf()
    nondet d = Set(true, false).oneOf()
    initWith(b, d)
  }

  // `if self.boundary.is_none() { return false; }` before touching `setup`.
  action initNoBoundary(t: int): bool = all {
    not(hasBoundary),
    callerState.get(t) == Idle,
    callerState' = callerState.set(t, RejectedNoBoundary),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "initNoBoundary",
  }

  // t_inst: under a single `setup.lock()`, observe `None`, install `Some(t)`,
  // and release the guard before reading `bus.subscribers()`.
  action initInstall(t: int): bool = all {
    hasBoundary,
    callerState.get(t) == Idle,
    slot == 0,
    slot' = t,
    callerState' = callerState.set(t, Installed),
    hasBoundary' = hasBoundary,
    debug' = debug,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = track(seen, hasBoundary, t, winners),
    lastAction' = "initInstall",
  }

  // t_snap: after releasing `setup.lock()`, snapshot `bus.subscribers()`,
  // publish one initialization Debug when `debug` is enabled, send `Register`
  // for each initial subscriber, and return `true`.
  action initSnapshotAndRegister(t: int): bool = {
    val winnersAfter = winners.union(Set(t))
    all {
      callerState.get(t) == Installed,
      winners' = winnersAfter,
      initDebugs' = if (debug) initDebugs.append(t) else initDebugs,
      registeredBy' = registeredBy.set(t, registeredBy.get(t).union(busSubs)),
      registeredFromInit' = registeredFromInit.set(t, registeredFromInit.get(t).union(busSubs)),
      callerState' = callerState.set(t, Won),
      hasBoundary' = hasBoundary,
      debug' = debug,
      slot' = slot,
      busSubs' = busSubs,
      subState' = subState,
      loserDebugs' = loserDebugs,
      seen' = track(seen, hasBoundary, slot, winnersAfter),
      lastAction' = "initSnapshotAndRegister",
    }
  }

  // Loser path: under `setup.lock()`, observe `Some(present)`, release guard,
  // publish one loser Debug naming `t` and `present` when `debug` is enabled,
  // register 0 subscribers, and return `false`.
  action initReject(t: int): bool = all {
    hasBoundary,
    callerState.get(t) == Idle,
    slot != 0,
    loserDebugs' = if (debug) loserDebugs.append({ mine: t, present: slot }) else loserDebugs,
    callerState' = callerState.set(t, Lost),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "initReject",
  }

  // t_add: `self.bus.subscribe(Some(s), class)`.
  action subscribeAdd(c: int, s: int): bool = all {
    subState.get(c) == SubIdle,
    busSubs' = busSubs.union(Set(s)),
    subState' = subState.set(c, SubAdded(s)),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    callerState' = callerState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "subscribeAdd",
  }

  pure def isSubAdded(st: SubState): bool = match st {
    | SubAdded(_) => true
    | _ => false
  }

  pure def subAddedTarget(st: SubState): int = match st {
    | SubAdded(s) => s
    | _ => 0
  }

  pure def isSnapshotted(st: CallerState): bool = match st {
    | Snapshotted(_) => true
    | _ => false
  }

  pure def snapshotOf(st: CallerState): Set[int] = match st {
    | Snapshotted(snap) => snap
    | _ => Set()
  }

  // t_reg: `self.register_with_unsubscriber(&s)` reads `setup.lock().unsubscriber`
  // and posts `Register` when both a boundary and an installed unsubscriber exist.
  action subscribeRegister(c: int): bool = {
    val st = subState.get(c)
    val s = subAddedTarget(st)
    all {
      isSubAdded(st),
      registeredBy' =
        if (hasBoundary and slot != 0)
          registeredBy.set(slot, registeredBy.get(slot).union(Set(s)))
        else
          registeredBy,
      subState' = subState.set(c, SubDone),
      hasBoundary' = hasBoundary,
      debug' = debug,
      slot' = slot,
      busSubs' = busSubs,
      callerState' = callerState,
      winners' = winners,
      initDebugs' = initDebugs,
      loserDebugs' = loserDebugs,
      registeredFromInit' = registeredFromInit,
      seen' = seen,
      lastAction' = "subscribeRegister",
    }
  }

  // --- Negative control (i): check/store split across two `setup.lock()` calls ---
  action bugCheckEmpty(t: int): bool = all {
    hasBoundary,
    callerState.get(t) == Idle,
    slot == 0,
    callerState' = callerState.set(t, CheckedEmpty),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "bugCheckEmpty",
  }

  action bugStoreAfterCheck(t: int): bool = all {
    callerState.get(t) == CheckedEmpty,
    slot' = t,
    callerState' = callerState.set(t, Installed),
    hasBoundary' = hasBoundary,
    debug' = debug,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = track(seen, hasBoundary, t, winners),
    lastAction' = "bugStoreAfterCheck",
  }

  // --- Negative control (ii): reverse order `t_snap < t_inst` ---
  action bugSnapshotBeforeInstall(t: int): bool = all {
    hasBoundary,
    callerState.get(t) == Idle,
    slot == 0,
    callerState' = callerState.set(t, Snapshotted(busSubs)),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "bugSnapshotBeforeInstall",
  }

  action bugInstallFromSnapshot(t: int): bool = {
    val st = callerState.get(t)
    val snap = snapshotOf(st)
    val winnersAfter = winners.union(Set(t))
    all {
      isSnapshotted(st),
      slot == 0,
      slot' = t,
      winners' = winnersAfter,
      initDebugs' = if (debug) initDebugs.append(t) else initDebugs,
      registeredBy' = registeredBy.set(t, registeredBy.get(t).union(snap)),
      registeredFromInit' = registeredFromInit.set(t, registeredFromInit.get(t).union(snap)),
      callerState' = callerState.set(t, Won),
      hasBoundary' = hasBoundary,
      debug' = debug,
      busSubs' = busSubs,
      subState' = subState,
      loserDebugs' = loserDebugs,
      seen' = track(seen, hasBoundary, t, winnersAfter),
      lastAction' = "bugInstallFromSnapshot",
    }
  }

  // --- Negative control (iii): installing before checking `hasBoundary` ---
  action bugInstallBeforeBoundaryCheck(t: int): bool = all {
    callerState.get(t) == Idle,
    slot == 0,
    slot' = t,
    callerState' = callerState.set(t, Installed),
    hasBoundary' = hasBoundary,
    debug' = debug,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    loserDebugs' = loserDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = track(seen, hasBoundary, t, winners),
    lastAction' = "bugInstallBeforeBoundaryCheck",
  }

  // --- Negative control (iv): emitting init Debug even when `debug == false` ---
  action bugInitEmitsDebugWhenDisabled(t: int): bool = {
    val winnersAfter = winners.union(Set(t))
    all {
      callerState.get(t) == Installed,
      winners' = winnersAfter,
      initDebugs' = initDebugs.append(t),
      registeredBy' = registeredBy.set(t, registeredBy.get(t).union(busSubs)),
      registeredFromInit' = registeredFromInit.set(t, registeredFromInit.get(t).union(busSubs)),
      callerState' = callerState.set(t, Won),
      hasBoundary' = hasBoundary,
      debug' = debug,
      slot' = slot,
      busSubs' = busSubs,
      subState' = subState,
      loserDebugs' = loserDebugs,
      seen' = track(seen, hasBoundary, slot, winnersAfter),
      lastAction' = "bugInitEmitsDebugWhenDisabled",
    }
  }

  // --- Negative control (v): emitting loser Debug even when `debug == false` ---
  action bugRejectEmitsDebugWhenDisabled(t: int): bool = all {
    hasBoundary,
    callerState.get(t) == Idle,
    slot != 0,
    loserDebugs' = loserDebugs.append({ mine: t, present: slot }),
    callerState' = callerState.set(t, Lost),
    hasBoundary' = hasBoundary,
    debug' = debug,
    slot' = slot,
    busSubs' = busSubs,
    subState' = subState,
    winners' = winners,
    initDebugs' = initDebugs,
    registeredBy' = registeredBy,
    registeredFromInit' = registeredFromInit,
    seen' = seen,
    lastAction' = "bugRejectEmitsDebugWhenDisabled",
  }

  action step = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      initNoBoundary(t),
      initInstall(t),
      initSnapshotAndRegister(t),
      initReject(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  // Broken step actions for `quint run --step=... --invariant=invariant`.
  action stepBugCheckStoreSplit = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      initNoBoundary(t),
      bugCheckEmpty(t),
      bugStoreAfterCheck(t),
      initSnapshotAndRegister(t),
      initReject(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  action stepBugReverseSnapshot = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      initNoBoundary(t),
      bugSnapshotBeforeInstall(t),
      bugInstallFromSnapshot(t),
      initReject(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  action stepBugNoBoundaryGuard = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      bugInstallBeforeBoundaryCheck(t),
      initSnapshotAndRegister(t),
      initReject(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  action stepBugInitDebugWhenDisabled = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      initNoBoundary(t),
      initInstall(t),
      bugInitEmitsDebugWhenDisabled(t),
      initReject(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  action stepBugRejectDebugWhenDisabled = {
    nondet t = INIT_CALLERS.oneOf()
    nondet c = SUB_CALLERS.oneOf()
    nondet s = SUBSCRIBERS.oneOf()
    any {
      initNoBoundary(t),
      initInstall(t),
      initSnapshotAndRegister(t),
      bugRejectEmitsDebugWhenDisabled(t),
      subscribeAdd(c, s),
      subscribeRegister(c),
    }
  }

  // No init_unsubscriber or subscribe call is currently between its two steps.
  val quiescent =
    INIT_CALLERS.forall(t => match callerState.get(t) {
      | Installed => false
      | CheckedEmpty => false
      | Snapshotted(_) => false
      | _ => true
    })
    and SUB_CALLERS.forall(c => match subState.get(c) {
      | SubAdded(_) => false
      | _ => true
    })

  val atMostOneWinner = winners.size() <= 1
  val atMostOneInitDebug = initDebugs.length() <= 1
  val slotHoldsWinner =
    winners.forall(w => slot == w)
    and initDebugs.indices().forall(i => slot == initDebugs[i])
  val onlyWinnerRegisters =
    INIT_CALLERS.forall(t =>
      (t != slot) implies (registeredBy.get(t) == Set() and registeredFromInit.get(t) == Set())
    )
  val noInstallWithoutBoundary =
    not(hasBoundary) implies (
      slot == 0 and winners == Set() and initDebugs.length() == 0 and loserDebugs.length() == 0
    )
  val loserDebugMatchesSlot =
    loserDebugs.indices().forall(i =>
      val d = loserDebugs[i]
      d.present == slot and d.mine != d.present and callerState.get(d.mine) == Lost
    )
  val noDebugWhenDisabled =
    not(debug) implies (initDebugs.length() == 0 and loserDebugs.length() == 0)
  val loserDebugCountMatchesLosers =
    debug implies (loserDebugs.length() == INIT_CALLERS.filter(t => callerState.get(t) == Lost).size())
  val initDebugCountMatchesWinners =
    debug implies (initDebugs.length() == winners.size())
  val noLostRegistration =
    (quiescent and slot != 0) implies busSubs.subseteq(registeredBy.get(slot))

  invariant contractKept = contract::contractHolds(seen)

  val invariant =
    contractKept
    and atMostOneWinner
    and atMostOneInitDebug
    and slotHoldsWinner
    and onlyWinnerRegisters
    and noInstallWithoutBoundary
    and noDebugWhenDisabled
    and loserDebugMatchesSlot
    and loserDebugCountMatchesLosers
    and initDebugCountMatchesWinners
    and noLostRegistration

  // (b) Reachability witnesses for `quint run --witnesses`.
  val sawInitNoBoundary = lastAction == "initNoBoundary"
  val sawInitInstall = lastAction == "initInstall"
  val sawInitSnapshotAndRegister = lastAction == "initSnapshotAndRegister"
  val sawInitReject = lastAction == "initReject"
  val sawSubscribeAdd = lastAction == "subscribeAdd"
  val sawSubscribeRegister = lastAction == "subscribeRegister"
  val sawOverlapSubscribeBetweenInstallAndSnapshot =
    INIT_CALLERS.exists(t => callerState.get(t) == Installed)
    and SUB_CALLERS.exists(c => match subState.get(c) {
      | SubAdded(_) => true
      | _ => false
    })
  val sawRejectDuringInstallWindow =
    INIT_CALLERS.exists(t => callerState.get(t) == Installed) and loserDebugs.length() > 0
  val sawQuiescentWithWinnerAndLoser =
    quiescent and winners.size() == 1 and loserDebugs.length() >= 1 and busSubs.size() >= 1
  val sawQuiescentWithDebugDisabled =
    quiescent
    and not(debug)
    and winners.size() == 1
    and INIT_CALLERS.exists(t => callerState.get(t) == Lost)
    and initDebugs.length() == 0
    and loserDebugs.length() == 0

  // Positive scenario: 3 callers race; caller 2 rejects during caller 1's
  // t_inst..t_snap window and caller 3 rejects afterward.
  run singleWinnerAndTwoLosersTest =
    initWith(true, true)
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(initInstall(1))
      .then(initReject(2))
      .then(initSnapshotAndRegister(1))
      .then(initReject(3))
      .expect(
        quiescent
        and slot == 1
        and winners == Set(1)
        and initDebugs == List(1)
        and loserDebugs == List({ mine: 2, present: 1 }, { mine: 3, present: 1 })
        and registeredBy.get(1) == Set(1)
        and registeredBy.get(2) == Set()
        and registeredBy.get(3) == Set()
        and invariant
      )

  // Positive scenario: with debug == false, winner and losers still converge
  // without emitting initDebugs or loserDebugs.
  run debugDisabledSuppressesInitAndLoserDebugTest =
    initWith(true, false)
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(initInstall(1))
      .then(initReject(2))
      .then(initSnapshotAndRegister(1))
      .then(initReject(3))
      .expect(
        quiescent
        and not(debug)
        and slot == 1
        and winners == Set(1)
        and initDebugs == List()
        and loserDebugs == List()
        and registeredBy.get(1) == Set(1)
        and registeredBy.get(2) == Set()
        and registeredBy.get(3) == Set()
        and invariant
      )

  // Positive scenario: concurrent subscribe interleaves between t_inst and t_snap,
  // and another subscribe arrives after t_snap; neither is lost.
  run concurrentSubscribeAroundInstallWindowTest =
    initWith(true, true)
      .then(initInstall(1))
      .then(subscribeAdd(1, 1))
      .then(initSnapshotAndRegister(1))
      .then(subscribeRegister(1))
      .then(subscribeAdd(2, 2))
      .then(subscribeRegister(2))
      .expect(
        quiescent
        and slot == 1
        and busSubs == Set(1, 2)
        and registeredBy.get(1) == Set(1, 2)
        and invariant
      )

  // Positive scenario: without a boundary, init_unsubscriber rejects without
  // installing or publishing any Debug event.
  run noBoundaryRejectsWithoutInstallOrDebugTest =
    initWith(false, true)
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(initNoBoundary(1))
      .then(initNoBoundary(2))
      .expect(
        quiescent
        and slot == 0
        and winners == Set()
        and initDebugs == List()
        and loserDebugs == List()
        and invariant
      )

  // (a)(i) Negative control: splitting check and store across two setup locks
  // lets two callers both win, publish two init Debugs, and register initial
  // subscribers to a non-slot unsubscriber.
  run bugCheckStoreSplitViolatesSingleWinnerTest =
    initWith(true, true)
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(bugCheckEmpty(1))
      .then(bugCheckEmpty(2))
      .then(bugStoreAfterCheck(1))
      .then(bugStoreAfterCheck(2))
      .then(initSnapshotAndRegister(1))
      .then(initSnapshotAndRegister(2))
      .expect(
        not(atMostOneWinner)
        and not(atMostOneInitDebug)
        and not(onlyWinnerRegisters)
        and not(invariant)
      )

  // (a)(ii) Negative control: taking bus.subscribers() before installing the
  // unsubscriber (t_snap < t_inst) loses a concurrent subscriber whose
  // subscribeRegister observed slot == 0.
  run bugReverseSnapshotLosesSubscriberTest =
    initWith(true, true)
      .then(bugSnapshotBeforeInstall(1))
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(bugInstallFromSnapshot(1))
      .expect(quiescent and not(noLostRegistration) and not(invariant))

  // (a)(iii) Negative control: installing before checking hasBoundary violates
  // noInstallWithoutBoundary on a stream whose system is already gone.
  run bugInstallBeforeBoundaryCheckViolatesNoBoundaryTest =
    initWith(false, true)
      .then(bugInstallBeforeBoundaryCheck(1))
      .expect(not(noInstallWithoutBoundary) and not(invariant))

  // (a)(iv) Negative control: publishing init Debug when debug == false
  // violates noDebugWhenDisabled.
  run bugInitDebugEmittedWhenDisabledViolatesInvariantTest =
    initWith(true, false)
      .then(subscribeAdd(1, 1))
      .then(subscribeRegister(1))
      .then(initInstall(1))
      .then(bugInitEmitsDebugWhenDisabled(1))
      .expect(not(noDebugWhenDisabled) and not(invariant))

  // (a)(v) Negative control: publishing loser Debug when debug == false
  // violates noDebugWhenDisabled.
  run bugRejectDebugEmittedWhenDisabledViolatesInvariantTest =
    initWith(true, false)
      .then(initInstall(1))
      .then(bugRejectEmitsDebugWhenDisabled(2))
      .expect(not(noDebugWhenDisabled) and not(invariant))
}
