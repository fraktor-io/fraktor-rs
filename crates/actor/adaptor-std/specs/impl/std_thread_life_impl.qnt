// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// How `StdExecutionHost` knows which threads have not ended (#2882). A thread gets its
// name at the first question and puts it into the set of live names. A thread-local value
// takes it out again when it drops.
//
// A thread ends in three steps: `close` starts its first destructor, `dropLife` comes
// between two of them, and `end` is the join. Every one of its destructors may ask, also
// for the first time. The name has no destructor, so it stays readable to the end.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step. A replay starts at `start`.
//
// | spec | Rust |
// |---|---|
// | `live`, `given` | `LIVE_THREADS`, `NEXT_THREAD` |
// | `name`, `life` of a thread | `THREAD`, `LIFE` |
// | `ask` | `StdExecutionHost::context_id`, `name_this_thread` |
// | `dropLife`, `end` | `Drop for ThreadLife` |
// | `answer` | `StdExecutionHost::is_context_live` |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): `ask` in
// `Closing` and `Closed` is the question from a destructor. A thread that never ends, or
// is killed, runs no `Drop` and stays live. A thread-local value drops after an unwind too.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-368
// spec: no counterpart.
// Differences: Pekko has no such set. The garbage collector clears a weak reference after the thread
// has gone, and Rust has no counterpart for that.
module std_thread_life_impl {
  import std_thread_life_rules as contract from "../boundary/std_thread_life_boundary"

  // fraktor-added: the threads of one walk.
  pure val THREADS = Set(1, 2)

  // fraktor-added: the stages and lives that go together.
  pure val LIVES: Set[{ stage: Stage, life: Life }] = Set(
    { stage: Unborn, life: NoLife },
    { stage: Running, life: NoLife },
    { stage: Running, life: Held },
    { stage: Closing, life: NoLife },
    { stage: Closing, life: Held },
    { stage: Closed, life: NoLife },
    { stage: Closed, life: Held },
    { stage: Closed, life: Dropped },
    { stage: Ended, life: NoLife },
    { stage: Ended, life: Dropped },
  )

  // fraktor-added: where a thread stands. `Closing` is its first destructor, `Closed` its last.
  type Stage = Unborn | Running | Closing | Closed | Ended

  // fraktor-added: the thread-local value that keeps the name among the live ones.
  type Life = NoLife | Held | Dropped

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  type Thread = { stage: Stage, name: int, life: Life }

  // fraktor-added: one record. The name 0 stands for a thread without one, and `given` counts the names.
  type State = { threads: int -> Thread, live: Set[int], given: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: two threads that have not started.
  pure val initial: State = {
    threads: THREADS.mapBy(_ => { stage: Unborn, name: 0, life: NoLife }),
    live: Set(),
    given: 0,
    seen: contract::initial,
  }

  // fraktor-added: what the host tells about the name of the thread `t`.
  pure def answer(s: State, t: int): contract::Answer =
    if (s.threads.get(t).name == 0) contract::Unknown
    else if (s.live.contains(s.threads.get(t).name)) contract::Live
    else contract::Departed

  // fraktor-added: the contract after the step from `before` to `after`, for the thread `t`.
  pure def answered(c: contract::Contract, before: State, after: State, t: int): contract::Contract =
    contract::answers(c, answer(before, t), answer(after, t),
      after.threads.get(t).stage == Running, after.threads.get(t).stage == Ended)

  // fraktor-added: `after` with what anybody can see of it.
  pure def told(before: State, after: State): State =
    { ...after, seen: answered(answered(after.seen, before, after, 1), before, after, 2) }

  // fraktor-added: the thread `t` goes to `stage`.
  pure def moved(s: State, t: int, stage: Stage): State =
    { ...s, threads: s.threads.set(t, { ...s.threads.get(t), stage: stage }) }

  // fraktor-added: the thread-local values of `t` drop, and its name leaves the set.
  pure def dropped(s: State, t: int): State =
    if (s.threads.get(t).life != Held) s
    else {
      ...s,
      threads: s.threads.set(t, { ...s.threads.get(t), life: Dropped }),
      live: s.live.exclude(Set(s.threads.get(t).name)),
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  pure def asked(s: State, t: int): State =
    if (s.threads.get(t).name != 0) s
    else {
      threads: s.threads.set(t, { ...s.threads.get(t), name: s.given + 1, life: Held }),
      live: s.live.union(Set(s.given + 1)),
      given: s.given + 1,
      seen: contract::names(s.seen, THREADS.exists(other => s.threads.get(other).name == s.given + 1)),
    }

  // fraktor-added: a thread that can ask, from its body or from a destructor.
  pure def isAwake(thread: Thread): bool =
    thread.stage == Running or thread.stage == Closing or thread.stage == Closed

  // fraktor-added: every rule that a step relies on.
  pure def isConsistent(s: State): bool = and {
    THREADS.forall(t => LIVES.contains({ stage: s.threads.get(t).stage, life: s.threads.get(t).life })),
    THREADS.forall(t => s.threads.get(t).name == 0 iff s.threads.get(t).life == NoLife),
    THREADS.forall(t => 0 <= s.threads.get(t).name and s.threads.get(t).name <= s.given),
    s.threads.get(1).name == s.threads.get(2).name implies s.given == 0,
    s.given == THREADS.filter(t => s.threads.get(t).name != 0).size(),
    s.live == THREADS.filter(t => s.threads.get(t).life == Held).map(t => s.threads.get(t).name),
  }

  // fraktor-added: the first state of a replay.
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant.
  action anywhere: bool = {
    nondet one = LIVES.oneOf()
    nondet other = LIVES.oneOf()
    nondet isOneFirst = Bool.oneOf()
    val isOneNamed = one.life != NoLife
    val isOtherNamed = other.life != NoLife
    val oneName = if (not(isOneNamed)) 0 else if (isOtherNamed and not(isOneFirst)) 2 else 1
    val otherName = if (not(isOtherNamed)) 0 else if (isOneNamed and isOneFirst) 2 else 1
    val isOneLive = one.life == Held
    val isOtherLive = other.life == Held
    state' = {
      threads: Map(
        1 -> { stage: one.stage, name: oneName, life: one.life },
        2 -> { stage: other.stage, name: otherName, life: other.life },
      ),
      live: (if (isOneLive) Set(oneName) else Set()).union(if (isOtherLive) Set(otherName) else Set()),
      given: (if (isOneNamed) 1 else 0) + (if (isOtherNamed) 1 else 0),
      seen: contract::initial,
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // fraktor-added: the thread starts and has not asked yet.
  action spawn(t: int): bool = all {
    state.threads.get(t).stage == Unborn,
    state' = told(state, moved(state, t, Running)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:356-362
  action ask(t: int): bool = all {
    isAwake(state.threads.get(t)),
    state' = told(state, asked(state, t)),
  }

  // fraktor-added: the body of the thread is over, and its first destructor runs.
  action close(t: int): bool = all {
    state.threads.get(t).stage == Running,
    state' = told(state, moved(state, t, Closing)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  action dropLife(t: int): bool = all {
    state.threads.get(t).stage == Closing,
    state' = told(state, moved(dropped(state, t), t, Closed)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  action end(t: int): bool = all {
    state.threads.get(t).stage == Closed,
    state' = told(state, moved(dropped(state, t), t, Ended)),
  }

  // fraktor-added: next-state relation of the model. Two ended threads rest.
  action step: bool = {
    nondet t = THREADS.oneOf()
    any { spawn(t), ask(t), close(t), dropLife(t), end(t), rest }
  }

  // fraktor-added: both threads have ended, and the host is asked once more.
  action rest: bool = all {
    THREADS.forall(t => state.threads.get(t).stage == Ended),
    state' = told(state, state),
  }

  // fraktor-added: negative control, the name of a thread stays live while its last destructor runs.
  action mutantDropLifeKeepsTheName(t: int): bool = all {
    state.threads.get(t).stage == Closing,
    state' = told(state, { ...moved(dropped(state, t), t, Closed), live: state.live }),
  }

  // fraktor-added: negative control, a name that a destructor asked for stays live for good.
  action mutantEndKeepsTheName(t: int): bool = all {
    state.threads.get(t).stage == Closed,
    state' = told(state, { ...moved(dropped(state, t), t, Ended), live: state.live }),
  }

  // fraktor-added: negative control, a named thread does not enter the set and counts as departed.
  action mutantAskStaysUnlisted(t: int): bool = all {
    isAwake(state.threads.get(t)),
    state' = told(state, { ...asked(state, t), live: state.live }),
  }

  // fraktor-added: negative control, a question after the drop puts the name back.
  action mutantAskRevives(t: int): bool = all {
    isAwake(state.threads.get(t)),
    state' = told(state, { ...asked(state, t), live: asked(state, t).live.union(Set(asked(state, t).threads.get(t).name)) }),
  }

  // fraktor-added: the walks of `mutantDropLifeKeepsTheName`.
  action mutantStepDropLifeKeepsTheName: bool = {
    nondet t = THREADS.oneOf()
    any { spawn(t), ask(t), close(t), mutantDropLifeKeepsTheName(t), end(t), rest }
  }

  // fraktor-added: the walks of `mutantEndKeepsTheName`.
  action mutantStepEndKeepsTheName: bool = {
    nondet t = THREADS.oneOf()
    any { spawn(t), ask(t), close(t), dropLife(t), mutantEndKeepsTheName(t), rest }
  }

  // fraktor-added: the walks of `mutantAskStaysUnlisted`.
  action mutantStepAskStaysUnlisted: bool = {
    nondet t = THREADS.oneOf()
    any { spawn(t), mutantAskStaysUnlisted(t), close(t), dropLife(t), end(t), rest }
  }

  // fraktor-added: the walks of `mutantAskRevives`.
  action mutantStepAskRevives: bool = {
    nondet t = THREADS.oneOf()
    any { spawn(t), mutantAskRevives(t), close(t), dropLife(t), end(t), rest }
  }

  // fraktor-added: the rules that the induction needs.
  val consistent: bool = isConsistent(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    consistent,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92
  run aThreadIsLiveUntilItsValuesDropTest = start
    .then(spawn(1)).then(ask(1)).expect(answer(state, 1) == contract::Live and invariant)
    .then(close(1)).expect(answer(state, 1) == contract::Live and invariant)
    .then(dropLife(1)).expect(answer(state, 1) == contract::Departed and invariant)
    .then(ask(1)).then(end(1)).expect(answer(state, 1) == contract::Departed and state.live == Set() and invariant)

  // fraktor-added: the end of one thread leaves the other one live.
  run anEndLeavesTheOtherLiveTest = start
    .then(spawn(1)).then(spawn(2)).then(ask(2)).then(ask(1))
    .then(close(1)).then(dropLife(1)).then(end(1))
    .expect(answer(state, 1) == contract::Departed and answer(state, 2) == contract::Live and invariant)

  // fraktor-added: the last destructor asks first, and the name goes with the thread.
  run aNameGivenAtTheEndDoesNotStayTest = start
    .then(spawn(1)).then(close(1)).then(dropLife(1)).then(ask(1))
    .expect(answer(state, 1) == contract::Live and invariant)
    .then(end(1)).expect(answer(state, 1) == contract::Departed and state.live == Set() and invariant)

  // fraktor-added: both threads end, and only the names stay.
  run bothThreadsEndTest = start
    .then(spawn(1)).then(ask(1)).then(close(1)).then(dropLife(1)).then(end(1))
    .then(spawn(2)).then(close(2)).then(dropLife(2)).then(end(2)).then(rest)
    .expect(answer(state, 1) == contract::Departed and answer(state, 2) == contract::Unknown and invariant)

  // fraktor-added: the negative control breaks the rules of the set.
  run mutantDropLifeKeepsTheNameTest = start
    .then(spawn(1)).then(ask(1)).then(close(1)).then(mutantDropLifeKeepsTheName(1)).then(end(1))
    .expect(answer(state, 1) == contract::Live and state.seen.keptTheEnded and not(invariant))

  // fraktor-added: the negative control keeps the name of an ended thread.
  run mutantEndKeepsTheNameTest = start
    .then(spawn(1)).then(close(1)).then(dropLife(1)).then(ask(1)).then(mutantEndKeepsTheName(1))
    .expect(answer(state, 1) == contract::Live and state.seen.keptTheEnded and not(invariant))

  // fraktor-added: the negative control calls a running thread departed.
  run mutantAskStaysUnlistedTest = start
    .then(spawn(1)).then(mutantAskStaysUnlisted(1))
    .expect(answer(state, 1) == contract::Departed and state.seen.lostTheLiving and not(invariant))

  // fraktor-added: the negative control brings a departed thread back.
  run mutantAskRevivesTest = start
    .then(spawn(1)).then(ask(1)).then(close(1)).then(dropLife(1)).then(mutantAskRevives(1))
    .expect(answer(state, 1) == contract::Live and state.seen.cameBack and not(invariant))
}
