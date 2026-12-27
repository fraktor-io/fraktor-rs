// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// When a new sending context makes a calling-thread mailbox look for the queues of
// departed ones (#2882). A sweep looks at every registered queue, so it starts only
// when at least half of 16 or more queues came after the sweep before.
//
// The model counts queues. Every message is taken before its context departs and no
// visit stays open, so a sweep forgets the queue of each departed context; what keeps
// such a queue is the subject of `calling_thread_queue_reclaim_impl.qnt`.
//
// `init` is any state that keeps the invariant, so `quint verify` proves it by
// induction in one step. A replay starts at `start`, with 14 live contexts: two short
// of a sweep, where each short-lived sender brings the count back to 16.
//
// | spec | Rust |
// |---|---|
// | `register` | `ContextQueues::register`, `CallingThreadQueueVisits::starts_sweep`, `ContextQueues::forget_departed` |
// | `depart` | the end of the context, which `ExecutionHost::is_context_live` tells |
// | `gather` | `CallingThreadQueue::gather_other_threads`, whose sweep no registration pays for |
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:83-106, testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133
// spec: no counterpart.
// Differences: Pekko collects at every registration. Here the new queues have to pay for a sweep.
module calling_thread_queue_sweep_impl {
  import calling_thread_queue_sweep_rules as contract from "../boundary/calling_thread_queue_sweep_boundary"

  // fraktor-added: the fewest queues at which a sweep starts.
  pure val SWEEP_FROM = 16

  // fraktor-added: bound of the live contexts, and of the numbers that `anywhere` chooses.
  pure val MAX_LIVE = 40

  // fraktor-added: one record. `departed` counts the queues of departed contexts that are still
  // registered, and `newQueues` the queues that came after the latest sweep.
  type State = { live: int, departed: int, newQueues: int, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the context that made the mailbox and 13 more, all live.
  pure val initial: State = {
    live: 14,
    departed: 0,
    newQueues: 13,
    seen: { registrations: 13, looks: 0, mostLive: 14 },
  }

  // fraktor-added: every queue of the mailbox.
  pure def registeredIn(s: State): int = s.live + s.departed

  // fraktor-added: the new queues are at least half of all.
  pure def startsSweep(registered: int, newQueues: int): bool =
    registered >= SWEEP_FROM and registered <= 2 * newQueues

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:101-106
  pure def withNewQueue(s: State): State = {
    ...s,
    live: s.live + 1,
    newQueues: s.newQueues + 1,
    seen: contract::registers(s.seen, s.live + 1),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:83-92
  pure def swept(s: State): State = { ...s, departed: 0, newQueues: 0 }

  // fraktor-added: a sweep that a registration has started.
  pure def paidSweep(s: State): State = { ...swept(s), seen: contract::sweeps(s.seen, registeredIn(s)) }

  // fraktor-added: every rule that a step relies on. Each new queue has two looks left.
  pure def isConsistent(s: State): bool = and {
    1 <= s.live,
    0 <= s.departed,
    0 <= s.newQueues,
    0 <= s.seen.looks,
    s.live <= s.seen.mostLive,
    registeredIn(s) - s.newQueues <= s.seen.mostLive,
    s.seen.looks + 2 * s.newQueues <= 2 * s.seen.registrations,
    not(startsSweep(registeredIn(s), s.newQueues)),
  }

  // fraktor-added: the first state of a replay.
  action start: bool = state' = initial

  // fraktor-added: any state that keeps the invariant. The choices are cut to fit each other.
  action anywhere: bool = {
    nondet kept = 1.to(MAX_LIVE).oneOf()
    nondet fresh = 0.to(MAX_LIVE).oneOf()
    nondet alive = 1.to(MAX_LIVE).oneOf()
    nondet moreLive = 0.to(MAX_LIVE).oneOf()
    nondet spent = 0.to(MAX_LIVE).oneOf()
    nondet unspent = 0.to(MAX_LIVE).oneOf()
    val newQueues = if (startsSweep(kept + fresh, fresh)) 0 else fresh
    val registered = kept + newQueues
    val live = if (alive <= registered) alive else registered
    val atLeast = if (live > kept) live else kept
    state' = {
      live: live,
      departed: registered - live,
      newQueues: newQueues,
      seen: {
        registrations: newQueues + spent,
        looks: if (unspent <= 2 * spent) 2 * spent - unspent else 0,
        mostLive: atLeast + moreLive,
      },
    }
  }

  // fraktor-added: the states that the induction starts from.
  action init: bool = any { start, anywhere }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:83-106
  action register: bool = {
    val after = withNewQueue(state)
    all {
      state.live < MAX_LIVE,
      state' = if (startsSweep(registeredIn(after), after.newQueues)) paidSweep(after) else after,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-88
  action depart: bool = all {
    state.live > 1,
    state' = { ...state, live: state.live - 1, departed: state.departed + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133
  action gather: bool = state' = swept(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { register, depart, gather }

  // fraktor-added: negative control, a sweep starts whenever the number of queues is a power of two.
  action mutantRegisterAtPowersOfTwo: bool = {
    val after = withNewQueue(state)
    all {
      state.live < MAX_LIVE,
      state' = if (Set(16, 32, 64).contains(registeredIn(after))) paidSweep(after) else after,
    }
  }

  // fraktor-added: negative control, a sweep does not start the count of new queues anew.
  action mutantRegisterKeepsTheCount: bool = {
    val after = withNewQueue(state)
    all {
      state.live < MAX_LIVE,
      state' = if (startsSweep(registeredIn(after), after.newQueues)) { ...paidSweep(after), newQueues: after.newQueues }
        else after,
    }
  }

  // fraktor-added: the walks of `mutantRegisterAtPowersOfTwo`.
  action mutantStepAtPowersOfTwo: bool = any { mutantRegisterAtPowersOfTwo, depart, gather }

  // fraktor-added: the walks of `mutantRegisterKeepsTheCount`.
  action mutantStepKeepsTheCount: bool = any { mutantRegisterKeepsTheCount, depart, gather }

  // fraktor-added: the promises, and the rules that the induction needs.
  val invariant: bool = and {
    contract::contractHolds(state.seen, registeredIn(state)),
    isConsistent(state),
  }

  // fraktor-added: after a sweep at 16, the short-lived senders that follow start none until as many
  // queues have come as the sweep left.
  run shortLivedSendersShareASweepTest = start
    .then(register).then(depart).then(register).then(depart)
    .expect(state.seen.looks == 16 and registeredIn(state) == 15 and state.newQueues == 0)
    .then(14.reps(_ => register.then(depart)))
    .expect(state.seen.looks == 16 and registeredIn(state) == 29 and invariant)
    .then(register)
    .expect(state.seen.looks == 46 and registeredIn(state) == 15 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:117-133
  run gatherForgetsTheDepartedTest = start
    .then(depart).then(depart).then(gather)
    .expect(state.live == 12 and state.departed == 0 and state.seen.looks == 0 and invariant)

  // fraktor-added: the negative control sweeps for each short-lived sender.
  run mutantRegisterAtPowersOfTwoTest = start
    .then(mutantRegisterAtPowersOfTwo).then(depart)
    .then(3.reps(_ => mutantRegisterAtPowersOfTwo.then(depart)))
    .expect(state.seen.looks == 48 and state.seen.registrations == 17 and not(invariant))

  // fraktor-added: the negative control sweeps again although one queue is new.
  run mutantRegisterKeepsTheCountTest = start
    .then(mutantRegisterKeepsTheCount).then(depart)
    .then(3.reps(_ => mutantRegisterKeepsTheCount.then(depart)))
    .expect(state.seen.looks == 48 and state.seen.registrations == 17 and not(invariant))
}
