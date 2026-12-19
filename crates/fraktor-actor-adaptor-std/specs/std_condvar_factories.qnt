// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Clean-room boundary specification of the factories that hand the kernel
// its waits (#1212):
//   - `CondvarSignalFactory`
//     (`crates/fraktor-actor-adaptor-std/src/condvar/signal_factory.rs`)
//     makes the `WakeSignal` of each dispatcher.
//   - `CondvarQueueConditionFactory`
//     (`crates/fraktor-actor-adaptor-std/src/condvar/queue_condition_factory.rs`)
//     makes the `QueueCondition`s of each bounded blocking queue.
//
// Contract (from the ports `WakeSignalFactory` and `QueueConditionFactory`):
//   - Each call makes a new instance of its own: a raise or a signal reaches
//     only the instance it was made on.
//   - A new signal starts lowered, and a new condition starts with no
//     waiter, so the first wait on either times out.
//
// The model makes two signals and two conditions, numbered 0 and 1. Waits
// are timed and run on the thread that raised or signalled, which the ports
// allow: a raise before the wait is kept, and so is a signal between enroll
// and the wait.
//
// Rust-specific transitions:
//   (1) in-flight / deferred : a raise or a signal that waits on an instance
//       until a later wait takes it.
//   (2) shared state : two instances that the factory should keep apart.
//
// Broken modes (negative controls):
//   SharedSignal    : (2) both signals are one, so a raise reaches both
//   RaisedSignal    : (1) a new signal starts raised
//   SharedCondition : (2) both conditions are one, so a signal reaches the
//                     waiter that enrolled first on either
module std_condvar_factories {
  type Mode =
    | Fixed
    | SharedSignal
    | RaisedSignal
    | SharedCondition

  type State = {
    mode: Mode,
    // The signals that are raised.
    raised: Set[int],
    // The conditions with an enrolled waiter, in the order they enrolled.
    enrolled: List[int],
    // The conditions whose waiter a signal reached.
    signalled: Set[int],
    waits: int,
    woke: bool,
    // Ghost: the same three under the contract, whatever the mode.
    ownRaised: Set[int],
    ownSignalled: Set[int],
    ownWoke: bool,
  }

  pure val INSTANCES = Set(0, 1)

  var s: State

  action initWith(mode: Mode): bool =
    s' = {
      mode: mode,
      raised: if (mode == RaisedSignal) INSTANCES else Set(),
      enrolled: List(),
      signalled: Set(),
      waits: 0,
      woke: false,
      ownRaised: Set(),
      ownSignalled: Set(),
      ownWoke: false,
    }

  action init = initWith(Fixed)

  pure def without(list: List[int], i: int): List[int] = list.select(x => x != i)

  action notifySignal(i: int): bool = all {
    s' = { ...s,
      raised: if (s.mode == SharedSignal) INSTANCES else s.raised.union(Set(i)),
      ownRaised: s.ownRaised.union(Set(i)),
    },
  }

  action waitSignal(i: int): bool = all {
    s.waits < 6,
    s' = { ...s,
      raised: if (s.mode == SharedSignal) Set() else s.raised.exclude(Set(i)),
      waits: s.waits + 1,
      woke: s.raised.contains(i),
      ownRaised: s.ownRaised.exclude(Set(i)),
      ownWoke: s.ownRaised.contains(i),
    },
  }

  action enroll(i: int): bool = all {
    not(s.enrolled.indices().exists(k => s.enrolled[k] == i)),
    s' = { ...s, enrolled: s.enrolled.append(i) },
  }

  // A signal on condition `i` reaches its enrolled waiter; one condition
  // shared by both reaches the waiter that enrolled first.
  action signalCondition(i: int): bool = {
    val waiting = s.enrolled.select(x => not(s.signalled.contains(x)))
    val own = if (s.enrolled.indices().exists(k => s.enrolled[k] == i)) Set(i) else Set()
    val reached =
      if (s.mode == SharedCondition)
        if (waiting.length() > 0) Set(waiting[0]) else Set()
      else own
    s' = { ...s, signalled: s.signalled.union(reached), ownSignalled: s.ownSignalled.union(own) }
  }

  action awaitCondition(i: int): bool = all {
    s.enrolled.indices().exists(k => s.enrolled[k] == i),
    s.waits < 6,
    s' = { ...s,
      enrolled: without(s.enrolled, i),
      signalled: s.signalled.exclude(Set(i)),
      waits: s.waits + 1,
      woke: s.signalled.contains(i),
      ownSignalled: s.ownSignalled.exclude(Set(i)),
      ownWoke: s.ownSignalled.contains(i),
    },
  }

  action idle = s' = s

  action step = nondet i = INSTANCES.oneOf() any {
    notifySignal(i),
    waitSignal(i),
    enroll(i),
    signalCondition(i),
    awaitCondition(i),
    idle,
  }

  // Every wait returns what the raises and signals made on its own instance
  // say: the factories keep instances apart and start them empty.
  val waitsSeeOnlyTheirOwnInstance = s.woke == s.ownWoke

  val invariant = waitsSeeOnlyTheirOwnInstance

  run eachSignalIsItsOwnTest =
    initWith(Fixed)
      .then(notifySignal(0))
      .then(waitSignal(1))
      .expect(not(s.woke) and invariant)
      .then(waitSignal(0))
      .expect(s.woke and s.waits == 2 and invariant)

  run aNewSignalStartsLoweredTest =
    initWith(Fixed)
      .then(waitSignal(0))
      .expect(not(s.woke) and invariant)
      .then(waitSignal(1))
      .expect(not(s.woke) and invariant)

  run eachConditionIsItsOwnTest =
    initWith(Fixed)
      .then(enroll(0))
      .then(enroll(1))
      .then(signalCondition(1))
      .then(awaitCondition(0))
      .expect(not(s.woke) and invariant)
      .then(awaitCondition(1))
      .expect(s.woke and s.waits == 2 and invariant)

  run aNewConditionHasNoWaiterTest =
    initWith(Fixed)
      .then(signalCondition(0))
      .then(enroll(0))
      .then(awaitCondition(0))
      .expect(not(s.woke) and invariant)

  // Negative controls: each broken run reaches a wait whose outcome the real
  // factories do not give.
  run sharedSignalWakesTheOtherTest =
    initWith(SharedSignal)
      .then(notifySignal(0))
      .then(waitSignal(1))
      .expect(s.woke and not(invariant))

  run raisedSignalWakesAtOnceTest =
    initWith(RaisedSignal)
      .then(waitSignal(0))
      .expect(s.woke and not(invariant))

  run sharedConditionReachesTheFirstTest =
    initWith(SharedCondition)
      .then(enroll(0))
      .then(enroll(1))
      .then(signalCondition(1))
      .then(awaitCondition(0))
      .expect(s.woke and not(invariant))
}
