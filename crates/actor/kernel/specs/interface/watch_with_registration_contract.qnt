// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The termination message that one watcher registers for one target, and what a
// second `watch` or `watchWith` for the same target does to it (#1468).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-132
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:206-371
// Differences: none.
//
// `checkWatchingSame` compares the registered and the requested message with
// `!=`, which calls `equals`. So it depends on the class of the message what
// the same message is (#2604):
//
// - `First` and `Second` are values of one class with `equals`. Each request
//   makes the value anew, and an equal value is the same message.
// - `Object` and `OtherObject` are two objects of one class without `equals`,
//   which hold the same. Each is the same message only as itself, so a request
//   for `Object` brings the one object again.
//
// Out of scope: watching itself, the user guardian, and the system messages
// (death_watch_impl.qnt has those).
module watch_with_registration_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:52
  type Message = First | Second | Object | OtherObject

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:26-30
  type Request = Plain | Custom(Message)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:30
  type Registration = NotWatching | Watching(Request)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-94
  type Received = NothingYet | GotTerminated | Got(Message)

  // fraktor-added: what the watcher and the log of its system show.
  type Observation = { targetAlive: bool, watching: bool, failures: int, received: Received }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-94
  pure def noticeOf(registration: Registration): Received =
    match registration {
      | NotWatching => NothingYet
      | Watching(request) => match request {
          | Plain => GotTerminated
          | Custom(message) => Got(message)
        }
    }

  // The watcher gets a notice only when the target has stopped, and then it no
  // longer watches it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-116
  pure def contractHolds(seen: Observation): bool = and {
    seen.targetAlive implies seen.received == NothingYet,
    seen.watching implies seen.targetAlive,
  }
}

module watch_with_registration_contract {
  import watch_with_registration_rules.*

  // fraktor-added: the last step, for the rules that compare two states.
  type Last = Started | Requested(Request) | Unwatched | TargetStopped

  // fraktor-added: what the state was before the last step.
  type Before = { registration: Registration, failures: int }

  // fraktor-added: one record for the registration, and for what it lets a user see.
  type State = { registration: Registration, seen: Observation, last: Last, before: Before }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:30-32
  pure val initial: State = {
    registration: NotWatching,
    seen: { targetAlive: true, watching: false, failures: 0, received: NothingYet },
    last: Started,
    before: { registration: NotWatching, failures: 0 },
  }

  // fraktor-added: the state after a step, which remembers the state before it.
  pure def after(s: State, last: Last): State =
    { ...s, last: last, before: { registration: s.registration, failures: s.seen.failures } }

  // A request for a watched target changes nothing when `same` says that the
  // message is the registered one, and fails the watcher otherwise.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:52-66
  pure def requested(s: State, request: Request, same: bool): State = {
    val told = after(s, Requested(request))
    match s.registration {
      | NotWatching => { ...told, registration: Watching(request), seen: { ...s.seen, watching: true } }
      | Watching(_) => if (same) told else { ...told, seen: { ...s.seen, failures: s.seen.failures + 1 } }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  pure def isRegistered(s: State, request: Request): bool = s.registration == Watching(request)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:30-32
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:36-50
  action watch: bool = all {
    state.seen.targetAlive,
    state' = requested(state, Plain, isRegistered(state, Plain)),
  }

  // fraktor-added: a `watchWith` of one message, for the scenarios.
  action watchWithMessage(message: Message): bool = all {
    state.seen.targetAlive,
    state' = requested(state, Custom(message), isRegistered(state, Custom(message))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:52-66
  action watchWith: bool = {
    nondet message = Set(First, Second, Object, OtherObject).oneOf()
    watchWithMessage(message)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:68-80
  action unwatch: bool = all {
    state.seen.targetAlive,
    state' = {
      ...after(state, Unwatched),
      registration: NotWatching,
      seen: { ...state.seen, watching: false },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:100-116
  action stopTarget: bool = all {
    state.seen.targetAlive,
    state' = {
      ...after(state, TargetStopped),
      registration: NotWatching,
      seen: { ...state.seen, targetAlive: false, watching: false, received: noticeOf(state.registration) },
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { watch, watchWith, unwatch, stopTarget }

  // fraktor-added: negative control, a second registration that never fails.
  action mutantNeverFails: bool = {
    nondet message = Set(First, Second, Object, OtherObject).oneOf()
    all {
      state.seen.targetAlive,
      state' = requested(state, Custom(message), true),
    }
  }

  // fraktor-added: negative control, the comparison by type alone from before #1468.
  action mutantComparesByTypeOnly: bool = {
    nondet message = Set(First, Second).oneOf()
    all {
      state.seen.targetAlive,
      state' = requested(
        state,
        Custom(message),
        isRegistered(state, Custom(First)) or isRegistered(state, Custom(Second))
      ),
    }
  }

  // fraktor-added: negative control, another object without `equals` that counts as the registered one (#2604).
  action mutantTakesAnotherObjectForTheSame: bool = {
    nondet message = Set(Object, OtherObject).oneOf()
    all {
      state.seen.targetAlive,
      state' = requested(
        state,
        Custom(message),
        isRegistered(state, Custom(Object)) or isRegistered(state, Custom(OtherObject))
      ),
    }
  }

  // fraktor-added: negative control, an object without `equals` that is not even equal to itself (#2604).
  action mutantRefusesTheSameObject: bool = {
    nondet message = Set(Object, OtherObject).oneOf()
    all {
      state.seen.targetAlive,
      state' = requested(state, Custom(message), false),
    }
  }

  // fraktor-added: walks that may take the mutant.
  action mutantStepNeverFails: bool = any { step, mutantNeverFails }

  // fraktor-added: walks that may take the mutant.
  action mutantStepComparesByTypeOnly: bool = any { step, mutantComparesByTypeOnly }

  // fraktor-added: walks that may take the mutant.
  action mutantStepTakesAnotherObjectForTheSame: bool = any { step, mutantTakesAnotherObjectForTheSame }

  // fraktor-added: walks that may take the mutant.
  action mutantStepRefusesTheSameObject: bool = any { step, mutantRefusesTheSameObject }

  // The first request registers its message. A later one keeps the
  // registration, and fails exactly when its message is another one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  val requestKeepsOrFails: bool =
    match state.last {
      | Requested(request) =>
          if (state.before.registration == NotWatching) and {
            state.registration == Watching(request),
            state.seen.failures == state.before.failures,
          } else and {
            state.registration == state.before.registration,
            state.seen.failures == state.before.failures
              + (if (state.before.registration == Watching(request)) 0 else 1),
          }
      | _ => state.seen.failures == state.before.failures
    }

  // The watcher receives the notice of the registration that it had.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-116
  val stopDeliversTheRegisteredNotice: bool =
    if (state.last == TargetStopped) state.seen.received == noticeOf(state.before.registration)
    else state.seen.received == NothingYet

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:82-132
  val invariant: bool = and {
    contractHolds(state.seen),
    state.seen.watching == (state.registration != NotWatching),
    requestKeepsOrFails,
    stopDeliversTheRegisteredNotice,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:206-214
  run watchTwiceIsIdempotentTest = init
    .then(watch)
    .then(watch).expect(state.seen.failures == 0 and invariant)
    .then(stopTarget).expect(state.seen.received == GotTerminated and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:241-250
  run watchWithAnEqualMessageIsIdempotentTest = init
    .then(watchWithMessage(First))
    .then(watchWithMessage(First)).expect(state.seen.failures == 0 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(First) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:349-360
  run watchWithAnotherValueFailsTest = init
    .then(watchWithMessage(First))
    .then(watchWithMessage(Second)).expect(state.seen.failures == 1 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(First) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:336-347
  run watchAfterWatchWithFailsTest = init
    .then(watchWithMessage(First))
    .then(watch).expect(state.seen.failures == 1 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(First) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:361-371
  run watchWithAfterWatchFailsTest = init
    .then(watch)
    .then(watchWithMessage(First)).expect(state.seen.failures == 1 and invariant)
    .then(stopTarget).expect(state.seen.received == GotTerminated and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala:282-308
  run redefinitionAfterUnwatchTest = init
    .then(watchWithMessage(First))
    .then(unwatch).expect(state.registration == NotWatching and invariant)
    .then(watchWithMessage(Second)).expect(state.seen.failures == 0 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(Second) and invariant)

  // The case of a class without `equals`, which the original takes too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  run watchWithTheSameObjectIsIdempotentTest = init
    .then(watchWithMessage(Object))
    .then(watchWithMessage(Object)).expect(state.seen.failures == 0 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(Object) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/DeathWatch.scala:126-132
  run watchWithAnotherObjectFailsTest = init
    .then(watchWithMessage(Object))
    .then(watchWithMessage(OtherObject)).expect(state.seen.failures == 1 and invariant)
    .then(stopTarget).expect(state.seen.received == Got(Object) and invariant)

  // fraktor-added: the negative control of #1468 breaks the invariant (#1798).
  run bugAcceptsAnotherValueTest = init
    .then(watchWithMessage(First))
    .then(state' = requested(state, Custom(Second), true)).expect(state.seen.failures == 0 and not(invariant))

  // fraktor-added: the negative control of #2604 breaks the invariant.
  run bugTakesAnotherObjectForTheSameTest = init
    .then(watchWithMessage(Object))
    .then(state' = requested(state, Custom(OtherObject), true)).expect(state.seen.failures == 0 and not(invariant))

  // fraktor-added: the negative control of #2604 breaks the invariant.
  run bugRefusesTheSameObjectTest = init
    .then(watchWithMessage(Object))
    .then(state' = requested(state, Custom(Object), false)).expect(state.seen.failures == 1 and not(invariant))
}
