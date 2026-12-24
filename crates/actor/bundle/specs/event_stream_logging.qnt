// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// event_stream_logging: the logging setup of an EventStream changed from
// several execution contexts at once (Issue #1225, Pekko v2.0.0
// event/Logging.scala LoggingBus: `guard`, `setLogLevel`, `startDefaultLoggers`).
//
// Pekko runs the whole of `setLogLevel` under `guard`, a ReentrantLock: a call
// from another thread waits, and a call from further in on the holder's own
// stack (a FunctionRef runs its handler on the caller's stack) enters again.
// `startDefaultLoggers` starts the UnhandledMessageForwarder under a fixed
// name, so a second start is refused and one forwarder runs.
//
// (c) Correspondence with production code (`crates/actor/kernel/src/kernel/event/event_stream.rs`
//     and `sync/reentrant_cell.rs`):
//
//   State variable  | Production state
//   ----------------+---------------------------------------------------------
//   level           | `StreamSetup.log_level` (1 = Error, 2 = Warning, 3 = Info, 4 = Debug)
//   subs            | The levels whose channel the default logger is subscribed to
//   owner, depth    | `Holder` of the guard, a `ReentrantCell`: the context that holds it (0 = free) and its entries
//   frames[c]       | The `set_log_level` calls of context `c` in progress, outermost first
//   nested          | Some call entered the guard while its own context already held it
//   stuck           | A call waits for a guard its own context holds (never for a context with a name)
//   fwdStarted      | `StreamSetup.forwarder_started`
//   forwarders      | Forwarders started (function references subscribed to `UnhandledMessage`)
//
//   Action               | Production code step
//   ---------------------+---------------------------------------------------------
//   setEnter(c, lvl)     | `set_log_level(lvl)`: `logging_guard.enter_as(context)`, then `logging_setup()` and `level_changes`
//   setApply(c)          | `change_logger_subscriptions` for the next change of the innermost call of `c`
//   setStore(c)          | `setup.lock().log_level = Some(lvl)`, then the entry is dropped
//   fwdStart(f)          | `start_unhandled_message_forwarder`: check and mark under one `setup` lock
//
// (a) Negative controls (broken variants proven to violate `invariant`):
//   (i)   No guard around the whole call (`bugEnter` / `bugStore`, `stepBugSplitLocks`), the
//         read, apply, and save of the code before #1225: breaks `otherContextsWait` and
//         `loggersFollowTheLevel`.
//   (ii)  A guard that its holder cannot enter again (`bugEnterSelfWait`, `stepBugNonReentrant`):
//         breaks `noSelfWait`.
//   (iii) The forwarder's check and mark under two locks (`bugFwdCheck` / `bugFwdMark`,
//         `stepBugForwarderSplit`): breaks `oneForwarder`.
//
// (b) Reachability witnesses (`val saw*`) for `quint run --witnesses`.
//
// (d) Bounds and what this model does not cover:
//   - 2 contexts, entries up to depth 2 per context, 2 forwarder callers, one default logger.
//   - A change of subscription is one step; the debug event a subscription publishes
//     before it changes the table is not modelled apart from it.
//   - The loggers are fixed by the initial `start_default_loggers`; replacing them is
//     covered by `event_stream_subscriptions.qnt`.
//   - A caller without a name (`ExecutionHost::context_id` and the boundary both
//     `None`) counts as another context; `reentrant_lock.qnt` covers it.
//   - Pekko makes no promise about the subscriptions after a nested call: the outer
//     call keeps the changes it computed before the inner one ran. `loggersFollowTheLevel`
//     is therefore checked only on traces without a nested entry.
module event_stream_logging {
  type Change = (int, bool)
  type Frame = { target: int, changes: List[Change] }

  pure val CONTEXTS = Set(1, 2)
  pure val FORWARDER_CALLERS = Set(1, 2)
  pure val LEVELS = Set(1, 2, 3, 4)
  pure val LEVEL_ORDER = List(1, 2, 3, 4)
  pure val MAX_DEPTH = 2

  var level: int
  var subs: Set[int]
  var owner: int
  var depth: int
  var frames: int -> List[Frame]
  var nested: bool
  var stuck: bool
  var fwdStarted: bool
  var fwdState: int -> str
  var forwarders: int
  var lastAction: str

  pure def accepted(lvl: int): Set[int] = LEVELS.filter(l => l <= lvl)

  // `level_changes`: first every level to subscribe, then every level to drop,
  // in the order `LoggingBus.setLogLevel` makes them.
  pure def levelChanges(previous: int, lvl: int): List[Change] =
    LEVEL_ORDER.foldl(List(), (acc, l) => if (l > previous and l <= lvl) acc.append((l, true)) else acc)
      .concat(LEVEL_ORDER.foldl(List(), (acc, l) => if (l <= previous and l > lvl) acc.append((l, false)) else acc))

  pure def applyChange(current: Set[int], change: Change): Set[int] =
    if (change._2) current.union(Set(change._1)) else current.exclude(Set(change._1))

  pure def top(stack: List[Frame]): Frame = stack[stack.length() - 1]

  pure def pop(stack: List[Frame]): List[Frame] = stack.slice(0, stack.length() - 1)

  pure def replaceTop(stack: List[Frame], frame: Frame): List[Frame] = pop(stack).append(frame)

  action initWith(start: int): bool = all {
    level' = start,
    subs' = accepted(start),
    owner' = 0,
    depth' = 0,
    frames' = CONTEXTS.mapBy(_ => List()),
    nested' = false,
    stuck' = false,
    fwdStarted' = false,
    fwdState' = FORWARDER_CALLERS.mapBy(_ => "idle"),
    forwarders' = 0,
    lastAction' = "init",
  }

  action init = {
    nondet level0 = LEVELS.oneOf()
    initWith(level0)
  }

  action keepForwarder: bool = all {
    fwdStarted' = fwdStarted,
    fwdState' = fwdState,
    forwarders' = forwarders,
  }

  action keepLogging: bool = all {
    level' = level,
    subs' = subs,
    owner' = owner,
    depth' = depth,
    frames' = frames,
    nested' = nested,
    stuck' = stuck,
  }

  // The guard lets `c` in: it is free or `c` holds it. Another context waits.
  def mayEnter(c: int): bool = owner == 0 or owner == c

  // The guard is free or held by `c` itself: enter it, then read the saved
  // level and compute the changes under it.
  action setEnter(c: int, lvl: int): bool = all {
    not(stuck),
    mayEnter(c),
    frames.get(c).length() < MAX_DEPTH,
    owner' = c,
    depth' = depth + 1,
    frames' = frames.set(c, frames.get(c).append({ target: lvl, changes: levelChanges(level, lvl) })),
    nested' = (nested or owner == c),
    level' = level,
    subs' = subs,
    stuck' = stuck,
    keepForwarder,
    lastAction' = "setEnter",
  }

  // The innermost call of `c` makes its next change of subscription.
  action setApply(c: int): bool = {
    val stack = frames.get(c)
    all {
      not(stuck),
      stack.length() > 0,
      top(stack).changes.length() > 0,
      subs' = applyChange(subs, top(stack).changes.head()),
      frames' = frames.set(c, replaceTop(stack, { ...top(stack), changes: top(stack).changes.tail() })),
      level' = level,
      owner' = owner,
      depth' = depth,
      nested' = nested,
      stuck' = stuck,
      keepForwarder,
      lastAction' = "setApply",
    }
  }

  // The innermost call of `c` saves its level and leaves the guard once.
  action setStore(c: int): bool = {
    val stack = frames.get(c)
    all {
      not(stuck),
      stack.length() > 0,
      top(stack).changes.length() == 0,
      level' = top(stack).target,
      frames' = frames.set(c, pop(stack)),
      depth' = depth - 1,
      owner' = if (depth == 1) 0 else owner,
      subs' = subs,
      nested' = nested,
      stuck' = stuck,
      keepForwarder,
      lastAction' = "setStore",
    }
  }

  // `start_unhandled_message_forwarder`: the check and the mark share one lock.
  action fwdStart(f: int): bool = all {
    fwdState.get(f) == "idle",
    fwdState' = fwdState.set(f, "done"),
    fwdStarted' = true,
    forwarders' = if (fwdStarted) forwarders else forwarders + 1,
    keepLogging,
    lastAction' = "fwdStart",
  }

  // --- Negative control (i): no guard around the whole call ---
  action bugEnter(c: int, lvl: int): bool = all {
    frames.get(c).length() == 0,
    frames' = frames.set(c, List({ target: lvl, changes: levelChanges(level, lvl) })),
    level' = level,
    subs' = subs,
    owner' = owner,
    depth' = depth,
    nested' = nested,
    stuck' = stuck,
    keepForwarder,
    lastAction' = "bugEnter",
  }

  action bugStore(c: int): bool = {
    val stack = frames.get(c)
    all {
      stack.length() > 0,
      top(stack).changes.length() == 0,
      level' = top(stack).target,
      frames' = frames.set(c, pop(stack)),
      subs' = subs,
      owner' = owner,
      depth' = depth,
      nested' = nested,
      stuck' = stuck,
      keepForwarder,
      lastAction' = "bugStore",
    }
  }

  // --- Negative control (ii): the holder cannot enter again ---
  action bugEnterSelfWait(c: int, lvl: int): bool = all {
    not(stuck),
    owner == c,
    stuck' = true,
    level' = level,
    subs' = subs,
    owner' = owner,
    depth' = depth,
    frames' = frames,
    nested' = nested,
    keepForwarder,
    lastAction' = "bugEnterSelfWait",
  }

  // --- Negative control (iii): the forwarder's check and mark under two locks ---
  action bugFwdCheck(f: int): bool = all {
    fwdState.get(f) == "idle",
    fwdState' = fwdState.set(f, if (fwdStarted) "done" else "checked"),
    fwdStarted' = fwdStarted,
    forwarders' = forwarders,
    keepLogging,
    lastAction' = "bugFwdCheck",
  }

  action bugFwdMark(f: int): bool = all {
    fwdState.get(f) == "checked",
    fwdState' = fwdState.set(f, "done"),
    fwdStarted' = true,
    forwarders' = forwarders + 1,
    keepLogging,
    lastAction' = "bugFwdMark",
  }

  action step = {
    nondet c = CONTEXTS.oneOf()
    nondet lvl = LEVELS.oneOf()
    nondet f = FORWARDER_CALLERS.oneOf()
    any {
      setEnter(c, lvl),
      setApply(c),
      setStore(c),
      fwdStart(f),
    }
  }

  action stepBugSplitLocks = {
    nondet c = CONTEXTS.oneOf()
    nondet lvl = LEVELS.oneOf()
    nondet f = FORWARDER_CALLERS.oneOf()
    any {
      bugEnter(c, lvl),
      setApply(c),
      bugStore(c),
      fwdStart(f),
    }
  }

  action stepBugNonReentrant = {
    nondet c = CONTEXTS.oneOf()
    nondet lvl = LEVELS.oneOf()
    nondet f = FORWARDER_CALLERS.oneOf()
    any {
      setEnter(c, lvl),
      bugEnterSelfWait(c, lvl),
      setApply(c),
      setStore(c),
      fwdStart(f),
    }
  }

  action stepBugForwarderSplit = {
    nondet c = CONTEXTS.oneOf()
    nondet lvl = LEVELS.oneOf()
    nondet f = FORWARDER_CALLERS.oneOf()
    any {
      setEnter(c, lvl),
      setApply(c),
      setStore(c),
      bugFwdCheck(f),
      bugFwdMark(f),
    }
  }

  val active = CONTEXTS.filter(c => frames.get(c).length() > 0)
  val quiescent = active == Set()

  // A context other than the holder never runs a call: it waits.
  val otherContextsWait = active.size() <= 1
  // The guard records its holder and one entry per call in progress.
  val guardMatchesCalls =
    if (owner == 0) quiescent and depth == 0
    else active == Set(owner) and depth == frames.get(owner).length()
  // The holder's own entries always pass.
  val noSelfWait = not(stuck)
  // Once no call runs, the logger listens to exactly what the saved level accepts.
  val loggersFollowTheLevel = (quiescent and not(nested)) implies subs == accepted(level)
  // At most one forwarder is ever started.
  val oneForwarder = forwarders <= 1

  val invariant =
    otherContextsWait
    and guardMatchesCalls
    and noSelfWait
    and loggersFollowTheLevel
    and oneForwarder

  // (b) Reachability witnesses.
  val sawSetEnter = lastAction == "setEnter"
  val sawSetApply = lastAction == "setApply"
  val sawSetStore = lastAction == "setStore"
  val sawFwdStart = lastAction == "fwdStart"
  val sawNestedEntry = depth == MAX_DEPTH
  val sawNestedCallFinished = nested and quiescent
  val sawSecondForwarderRefused = FORWARDER_CALLERS.forall(f => fwdState.get(f) == "done") and forwarders == 1

  // Positive scenario: two contexts change the level one after the other.
  run serializedCallsTest =
    initWith(2)
      .then(setEnter(1, 4))
      .expect(not(mayEnter(2)))
      .then(setApply(1))
      .then(setApply(1))
      .then(setStore(1))
      .then(setEnter(2, 1))
      .then(setApply(2))
      .then(setApply(2))
      .then(setApply(2))
      .then(setStore(2))
      .expect(quiescent and level == 1 and subs == Set(1) and owner == 0 and invariant)

  // Positive scenario: a call from inside the holder's call enters again, and the
  // outer call saves its level last, as Pekko's ReentrantLock lets it.
  run sameContextEntersAgainTest =
    initWith(1)
      .then(setEnter(1, 3))
      .then(setApply(1))
      .then(setEnter(1, 2))
      .expect(depth == 2 and not(mayEnter(2)))
      .then(setApply(1))
      .then(setStore(1))
      .then(setApply(1))
      .then(setStore(1))
      .expect(quiescent and nested and level == 3 and subs == Set(1, 2, 3) and owner == 0 and depth == 0 and invariant)

  // Positive scenario: two callers start the forwarder; one forwarder runs.
  run oneForwarderTest =
    initWith(1)
      .then(fwdStart(1))
      .then(fwdStart(2))
      .expect(forwarders == 1 and fwdStarted and invariant)

  // (a)(i) Negative control: without the guard, two contexts read the same saved
  // level and the later save keeps a subscription the saved level drops.
  run bugSplitLocksViolatesTest =
    initWith(2)
      .then(bugEnter(1, 4))
      .then(bugEnter(2, 1))
      .then(setApply(1))
      .then(setApply(1))
      .then(setApply(2))
      .then(bugStore(1))
      .then(bugStore(2))
      .expect(
        quiescent and level == 1 and subs == Set(1, 3, 4)
        and not(loggersFollowTheLevel) and not(invariant)
      )

  run bugSplitLocksRunsTwoContextsTest =
    initWith(2)
      .then(bugEnter(1, 4))
      .then(bugEnter(2, 1))
      .expect(not(otherContextsWait) and not(invariant))

  // (a)(ii) Negative control: a guard its holder cannot enter again leaves the
  // inner call waiting for the outer one, which waits for the inner one.
  run bugNonReentrantWaitsForItselfTest =
    initWith(1)
      .then(setEnter(1, 3))
      .then(setApply(1))
      .then(bugEnterSelfWait(1, 2))
      .expect(not(noSelfWait) and not(invariant))

  // (a)(iii) Negative control: two callers pass the check before either marks.
  run bugForwarderSplitStartsTwoTest =
    initWith(1)
      .then(bugFwdCheck(1))
      .then(bugFwdCheck(2))
      .then(bugFwdMark(1))
      .then(bugFwdMark(2))
      .expect(forwarders == 2 and not(oneForwarder) and not(invariant))
}
