// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// The children a parent's child-terminated hook receives (#709).
//
// Pekko v2.0.0 `dungeon/FaultHandling.scala:327-351`: the parent first removes
// the child from its container (`removeChildAndGetStateChange`, :328), then
// calls `supervisorStrategy.handleChildTerminated(this, child, children)`
// (:335). `children` is every `ChildRestartStats` still in the container
// (`dungeon/ChildrenContainer.scala:134-135`, `:197-198`), so a child that is
// running a message and a child that has stopped but whose notice is still
// queued are both in it. The parent's mailbox handles every queued system
// message in one run (`Mailbox.processAllSystemMessages`), so `parentRun`
// handles the whole notice queue in order.
//
// `input` names the step and `target` the child it acts on (empty for none).
// One parent with two children. A child runs a message between
// `beginReceive` and `endReceive`; while it runs, another child may stop and
// the parent may run, as on another thread or from a nested drive of the
// system. A child stops only while it is not running a message.
module child_terminated_siblings {
  type Call = { child: str, siblings: Set[str] }
  type State = {
    input: str,
    target: str,
    container: Set[str],
    running: Set[str],
    stopped: Set[str],
    notices: List[str],
    calls: List[Call],
  }

  pure val Children = Set("a", "b")

  var state: State

  action init = state' = {
    input: "ready", target: "", container: Children, running: Set(), stopped: Set(), notices: [], calls: [],
  }

  pure def handleAll(container: Set[str], notices: List[str], calls: List[Call]): (Set[str], List[Call]) =
    notices.foldl((container, calls), (acc, child) => {
      val rest = acc._1.exclude(Set(child))
      (rest, acc._2.append({ child: child, siblings: rest }))
    })

  action beginReceive(child: str): bool = all {
    state.container.contains(child),
    not(state.stopped.contains(child)),
    state.running.size() == 0,
    state' = { ...state, input: "begin_receive", target: child, running: Set(child) },
  }

  action endReceive(child: str): bool = all {
    state.running.contains(child),
    state' = { ...state, input: "end_receive", target: child, running: Set() },
  }

  action stop(child: str): bool = all {
    state.container.contains(child),
    not(state.stopped.contains(child)),
    not(state.running.contains(child)),
    state' = {
      ...state,
      input: "stop",
      target: child,
      stopped: state.stopped.union(Set(child)),
      notices: state.notices.append(child),
    },
  }

  action parentRun: bool = all {
    state.notices.length() > 0,
    val handled = handleAll(state.container, state.notices, state.calls)
    state' = { ...state, input: "parent_run", target: "", container: handled._1, notices: [], calls: handled._2 },
  }

  action step = any {
    nondet child = Children.oneOf()
    any { beginReceive(child), endReceive(child), stop(child) },
    parentRun,
  }

  val invariant = {
    // Apalache requires constant range bounds, so check each prefix in call order.
    val history = state.calls.foldl({ remaining: Children, siblingsMatch: true }, (acc, call) => {
      val remaining = acc.remaining.exclude(Set(call.child))
      { remaining: remaining, siblingsMatch: acc.siblingsMatch and call.siblings == remaining }
    })
    all {
      history.siblingsMatch,
      state.container == history.remaining,
      state.notices.indices().forall(i => state.stopped.contains(state.notices[i])),
      state.running.intersect(state.stopped) == Set(),
    }
  }

  action parentRunBugRunningSiblingLeftOut: bool = all {
    state.notices.length() > 0,
    val res = handleAll(state.container.exclude(state.running), state.notices, state.calls)
    val removed = state.notices.foldl(Set(), (s, c) => s.union(Set(c)))
    state' = { ...state, input: "parent_run", target: "", container: state.container.exclude(removed), notices: [], calls: res._2 },
  }

  action parentRunBugQueuedSiblingLeftOut: bool = all {
    state.notices.length() > 0,
    val queued = state.notices.foldl(Set(), (s, c) => s.union(Set(c)))
    val res = state.notices.foldl((state.container, state.calls), (acc, c) => {
      val rem = acc._1.exclude(Set(c))
      (rem, acc._2.append({ child: c, siblings: rem.exclude(queued) }))
    })
    state' = { ...state, input: "parent_run", target: "", container: res._1, notices: [], calls: res._2 },
  }

  action parentRunBugTerminatedChildKept: bool = all {
    state.notices.length() > 0,
    val res = state.notices.foldl((state.container, state.calls), (acc, c) => {
      val rem = acc._1.exclude(Set(c))
      (rem, acc._2.append({ child: c, siblings: acc._1 }))
    })
    state' = { ...state, input: "parent_run", target: "", container: res._1, notices: [], calls: res._2 },
  }

  run runningSiblingTest = init.then(beginReceive("a")).then(stop("b")).then(parentRun).then(endReceive("a"))
    .expect(state.calls == [{ child: "b", siblings: Set("a") }] and invariant)

  run queuedSiblingTest = init.then(stop("a")).then(stop("b")).then(parentRun)
    .expect(state.calls == [{ child: "a", siblings: Set("b") }, { child: "b", siblings: Set() }] and invariant)

  run bugRunningSiblingLeftOutBreaksInvariantTest =
    init.then(beginReceive("a")).then(stop("b")).then(parentRunBugRunningSiblingLeftOut)
      .expect(state.calls == [{ child: "b", siblings: Set() }] and not(invariant))

  run bugQueuedSiblingLeftOutBreaksInvariantTest =
    init.then(stop("a")).then(stop("b")).then(parentRunBugQueuedSiblingLeftOut)
      .expect(state.calls == [{ child: "a", siblings: Set() }, { child: "b", siblings: Set() }] and not(invariant))

  run bugTerminatedChildKeptBreaksInvariantTest =
    init.then(beginReceive("a")).then(stop("b")).then(parentRunBugTerminatedChildKept)
      .expect(state.calls == [{ child: "b", siblings: Set("a", "b") }] and not(invariant))
}
