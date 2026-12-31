// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The table of the typed timers of one actor, while the `Eq` of a timer key runs (#3916).
//
// A key is a value of the user, and so is its equality. Whatever the actor asks of its timers, the
// lookup of the key may call the same timers again before it has an answer. Pekko looks a key up in an
// immutable `Map` that no lock guards, so such a call always returns. Here a lock guards the table, and
// the lookup has to run without it.
//
// Chosen order. A lookup sees the timers as they were when it began, as `timers.get(key)` does. What
// `Eq` changes meanwhile happens before the call that is looking the key up:
// - A start replaces the timer that the key names when the start ends its lookup, also one that `Eq`
//   started (`updated`).
// - A cancel that found a timer leaves none under the key, also none that `Eq` started (`-=`). One that
//   found none changes nothing.
// - A question answers for the timers when it was asked (`contains`).
// - The message of a timer that has ended is discarded, whatever `Eq` does.
//
// | spec | Rust |
// |---|---|
// | `startFirst`, `startSecond` | `TimerScheduler::start_single_timer` in the actor |
// | `cancelFirst`, `cancelSecond` | `TimerScheduler::cancel` in the actor |
// | `askFirst`, `askSecond` | `TimerScheduler::is_timer_active` in the actor |
// | `reenter*` | the same three calls from `Eq` of a key, which the lookup runs |
// | `finish` | `Eq` answers, and the actor goes on with its mailbox |
// | `elapse` | the scheduler sends the message of every timer to an actor that rests |
// | `elapseMeanwhile` | the scheduler sends them while `Eq` runs, so they wait in the mailbox |
// | `phase` | whether `Eq` runs (`Comparing`) inside the call that `call` names |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the lookup is in flight
// between any two other steps, and `Eq` is a callback that re-enters the timers. A key or a message is
// never dropped under the lock, but `Drop` has no step of its own: it re-enters as `Eq` does. An `Eq`
// that panics, a repeating timer and `cancel_all` are covered by tests of the real code.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:98-172
// Differences: Pekko has no spec for an `equals` that uses the timers. Its `updated` and `-` run `equals`
// once more and then write back the map that they read before, so a change that `equals` makes in that
// second lookup is lost while its scheduler task goes on. Here one lookup is enough, and the change stays.
module typed_timer_key_reentrancy_rules {
  // fraktor-added: two keys are enough to tell the timer of a key from the others.
  type Key = First | Second

  // `number` counts the starts, and is the message of the timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:34
  type Timer = { key: Key, number: int }

  // What the call that ended last has promised, until another call or the scheduler changes the timers.
  // `Nothing` also stands for a cancel without a timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  type Promise = Nothing | Started(Timer) | Cancelled(Key)

  // `reserved` are the timers whose message the scheduler has yet to send, `ended` the numbers of the
  // timers that were cancelled or replaced, and `heard` the messages that the behavior got.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  type Contract = {
    timers: List[Timer],
    reserved: List[Timer],
    ended: Set[int],
    heard: List[int],
    calls: int,
    returned: int,
    promise: Promise,
  }

  // fraktor-added: a helper of the model.
  pure def isIn(timers: List[Timer], timer: Timer): bool = timers.select(other => other == timer).length() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:163
  pure def names(timers: List[Timer], key: Key): bool = timers.select(timer => timer.key == key).length() > 0

  // The table is a map.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  pure def oneTimerForEachKey(c: Contract): bool =
    Set(First, Second).forall(key => c.timers.select(timer => timer.key == key).length() <= 1)

  // No timer loses its entry without its reservation.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  pure def noOrphans(c: Contract): bool = c.reserved.select(timer => not(isIn(c.timers, timer))).length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def nothingEndedIsHeard(c: Contract): bool =
    c.heard.select(number => number.in(c.ended)).length() == 0

  // No lock is held while `equals` runs, so a call from inside it comes back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  pure def everyCallReturns(c: Contract): bool = c.calls == c.returned

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  pure def promiseIsKept(c: Contract): bool = match c.promise {
    | Nothing => true
    | Started(timer) => isIn(c.timers, timer)
    | Cancelled(key) => not(names(c.timers, key))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def contractHolds(c: Contract): bool = and {
    oneTimerForEachKey(c),
    noOrphans(c),
    nothingEndedIsHeard(c),
    everyCallReturns(c),
    promiseIsKept(c),
  }
}

module typed_timer_key_reentrancy_boundary {
  import typed_timer_key_reentrancy_rules.*

  // fraktor-added: a bound on the timers of one walk.
  pure val MAX_STARTS: int = 6

  // What `isTimerActive` said last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  type Answer = NotAsked | Active | Inactive

  // What the actor does while a key is looked up. A start has the number of its timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  type Call = Starts(int) | Cancels | Asks | Discards

  // `before` are the timers when the lookup began. `Hangs` has no way out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:163
  type Phase = Rests | Comparing({ call: Call, key: Key, before: List[Timer] }) | Hangs

  // `mailbox` are the messages of timers that the actor has yet to take.
  // fraktor-added: one record for the contract, the lookup in flight and what the actor saw.
  type State = {
    seen: Contract,
    mailbox: List[Timer],
    next: int,
    phase: Phase,
    answer: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84-85
  pure val initial: State = {
    seen: { timers: [], reserved: [], ended: Set(), heard: [], calls: 0, returned: 0, promise: Nothing },
    mailbox: [],
    next: 1,
    phase: Rests,
    answer: NotAsked,
  }

  // fraktor-added: a helper of the model.
  pure def numbersOf(timers: List[Timer], key: Key): Set[int] =
    timers.foldl(Set(), (numbers, timer) => if (timer.key == key) numbers.union(Set(timer.number)) else numbers)

  // Cancels what `key` names, and forgets it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-153
  pure def ended(c: Contract, key: Key): Contract = {
    ...c,
    timers: c.timers.select(timer => timer.key != key),
    reserved: c.reserved.select(timer => timer.key != key),
    ended: c.ended.union(numbersOf(c.timers, key)),
  }

  // Adds a timer beside those that are there.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-137
  pure def added(c: Contract, timer: Timer): Contract =
    { ...c, timers: c.timers.append(timer), reserved: c.reserved.append(timer) }

  // The actor takes a message of a timer, and compares its key when its own timer has ended.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def taken(s: State, message: Timer): State =
    if (isIn(s.seen.timers, message))
      {
        ...s,
        seen: {
          ...s.seen,
          timers: s.seen.timers.select(timer => timer != message),
          heard: s.seen.heard.append(message.number),
        },
      }
    else if (s.seen.timers.length() == 0) s
    else { ...s, phase: Comparing({ call: Discards, key: message.key, before: s.seen.timers }) }

  // The actor works its mailbox off, until the lookup of a key holds it up.
  // fraktor-added: the mailbox runs until the actor rests or `Eq` runs.
  pure def drained(s: State): State =
    s.mailbox.foldl({ ...s, mailbox: [] }, (now, message) => match now.phase {
      | Rests => taken(now, message)
      | _ => { ...now, mailbox: now.mailbox.append(message) }
    })

  // `call` has found out whether `before` has a timer of `key`, and changes the timers of now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  pure def done(s: State, call: Call, key: Key, before: List[Timer]): State = match call {
    | Starts(number) => {
        ...s,
        seen: {
          ...added(ended(s.seen, key), { key: key, number: number }),
          promise: Started({ key: key, number: number }),
        },
      }
    | Cancels =>
        if (names(before, key)) { ...s, seen: { ...ended(s.seen, key), promise: Cancelled(key) } }
        else { ...s, seen: { ...s.seen, promise: Nothing } }
    | Asks => { ...s, answer: if (names(before, key)) Active else Inactive }
    | Discards => s
  }

  // A table without a timer has no key to compare with.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:113
  pure def begun(s: State, call: Call, key: Key): State =
    if (s.seen.timers.length() == 0) done(s, call, key, [])
    else {
      ...s,
      seen: { ...s.seen, promise: Nothing },
      phase: Comparing({ call: call, key: key, before: s.seen.timers }),
    }

  // A call that `Eq` makes returns before `Eq` does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  pure def reentered(s: State, call: Call, key: Key): State = {
    val after = done(s, call, key, s.seen.timers)
    { ...after, seen: { ...after.seen, calls: s.seen.calls + 1, returned: s.seen.returned + 1, promise: Nothing } }
  }

  // fraktor-added: whether `Eq` runs.
  pure def compares(s: State): bool = match s.phase {
    | Comparing(_) => true
    | _ => false
  }

  // `finishing` says what the call does once its key is compared.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def finished(s: State, finishing: (State, Call, Key, List[Timer]) => State): State = match s.phase {
    | Comparing(lookup) => drained(finishing({ ...s, phase: Rests }, lookup.call, lookup.key, lookup.before))
    | _ => s
  }

  // The timer that `Eq` started under the key stays beside the one of the start.
  // fraktor-added: the table after one look at the old timers.
  pure def doneBesideInner(s: State, call: Call, key: Key, before: List[Timer]): State = match call {
    | Starts(number) => {
        val old = s.seen.timers.select(timer => isIn(before, timer))
        val inner = s.seen.timers.select(timer => not(isIn(before, timer)))
        val without = ended({ ...s.seen, timers: old }, key)
        val both = {
          ...without,
          timers: without.timers.concat(inner),
          reserved: s.seen.reserved.select(timer => timer.key != key or isIn(inner, timer)),
        }
        { ...s, seen: { ...added(both, { key: key, number: number }), promise: Started({ key: key, number: number }) } }
      }
    | _ => done(s, call, key, before)
  }

  // The cancel ends only the timer that it found.
  // fraktor-added: the table after one look at the old timers.
  pure def doneButInner(s: State, call: Call, key: Key, before: List[Timer]): State = match call {
    | Cancels => {
        val inner = s.seen.timers.select(timer => not(isIn(before, timer)))
        if (names(inner, key)) { ...s, seen: { ...s.seen, promise: Cancelled(key) } } else done(s, call, key, before)
      }
    | _ => done(s, call, key, before)
  }

  // The question answers for the timers after `Eq` has changed them.
  // fraktor-added: the answer of a second look.
  pure def doneAfterwards(s: State, call: Call, key: Key, before: List[Timer]): State = match call {
    | Asks => done(s, call, key, s.seen.timers)
    | _ => done(s, call, key, before)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84-85
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action startFirst: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun({ ...state, next: state.next + 1 }, Starts(state.next), First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action startSecond: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun({ ...state, next: state.next + 1 }, Starts(state.next), Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-148
  action cancelFirst: bool = all {
    state.phase == Rests,
    state' = begun(state, Cancels, First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-148
  action cancelSecond: bool = all {
    state.phase == Rests,
    state' = begun(state, Cancels, Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action askFirst: bool = all {
    state.phase == Rests,
    state' = begun(state, Asks, First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action askSecond: bool = all {
    state.phase == Rests,
    state' = begun(state, Asks, Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action reenterStartFirst: bool = all {
    compares(state),
    state.next <= MAX_STARTS,
    state' = reentered({ ...state, next: state.next + 1 }, Starts(state.next), First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action reenterStartSecond: bool = all {
    compares(state),
    state.next <= MAX_STARTS,
    state' = reentered({ ...state, next: state.next + 1 }, Starts(state.next), Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-148
  action reenterCancelFirst: bool = all {
    compares(state),
    state' = reentered(state, Cancels, First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-148
  action reenterCancelSecond: bool = all {
    compares(state),
    state' = reentered(state, Cancels, Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action reenterAskFirst: bool = all {
    compares(state),
    state' = reentered(state, Asks, First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action reenterAskSecond: bool = all {
    compares(state),
    state' = reentered(state, Asks, Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  action finish: bool = all {
    compares(state),
    state' = finished(state, done),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-134
  action elapse: bool = all {
    state.phase == Rests,
    state.seen.reserved.length() > 0,
    state' = drained({ ...state, mailbox: state.seen.reserved, seen: { ...state.seen, reserved: [], promise: Nothing } }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-134
  action elapseMeanwhile: bool = all {
    compares(state),
    state.seen.reserved.length() > 0,
    state' = {
      ...state,
      mailbox: state.mailbox.concat(state.seen.reserved),
      seen: { ...state.seen, reserved: [], promise: Nothing },
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startFirst, startSecond, cancelFirst, cancelSecond, askFirst, askSecond,
    reenterStartFirst, reenterStartSecond, reenterCancelFirst, reenterCancelSecond, reenterAskFirst, reenterAskSecond,
    finish, elapse, elapseMeanwhile,
  }

  // fraktor-added: negative control, the lookup holds the lock, so the call waits for itself (#3916).
  action mutantReentrantCallHangs: bool = all {
    compares(state),
    state' = { ...state, phase: Hangs, seen: { ...state.seen, calls: state.seen.calls + 1 } },
  }

  // fraktor-added: negative control, a start that looks at the old timers only.
  action mutantStartKeepsInnerTimer: bool = all {
    compares(state),
    state' = finished(state, doneBesideInner),
  }

  // fraktor-added: negative control, a cancel that looks at the old timers only.
  action mutantCancelKeepsInnerTimer: bool = all {
    compares(state),
    state' = finished(state, doneButInner),
  }

  // fraktor-added: negative control, a question that looks at the timers of now.
  action mutantAnswerSeesInnerCalls: bool = all {
    compares(state),
    state' = finished(state, doneAfterwards),
  }

  // fraktor-added: the one walk of the negative control: start, start, hang.
  action mutantStepReentrantCallHangs: bool = any {
    all { state.next <= 2, startFirst },
    mutantReentrantCallHangs,
  }

  // fraktor-added: the one walk of the negative control: start, start, start in `Eq`, keep both, elapse.
  action mutantStepStartKeepsInnerTimer: bool = any {
    all { state.next <= 2, startFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantStartKeepsInnerTimer },
    all { state.next > 3, elapse },
  }

  // fraktor-added: the one walk of the negative control: start, cancel, start in `Eq`, keep it.
  action mutantStepCancelKeepsInnerTimer: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, cancelFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantCancelKeepsInnerTimer },
  }

  // fraktor-added: the one walk of the negative control: start, ask, cancel in `Eq`, answer for what is left.
  action mutantStepAnswerSeesInnerCalls: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.returned == 0, askFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantAnswerSeesInnerCalls },
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state.seen)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  run reentrantCallsReturnTest = init
    .then(startFirst).then(startFirst).then(reenterAskFirst).then(reenterCancelFirst).then(reenterStartFirst)
    .expect(state.seen.returned == 3 and compares(state) and invariant)
    .then(finish).expect(state.phase == Rests and state.seen.timers == [{ key: First, number: 2 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-137
  run startReplacesInnerTimerTest = init
    .then(startFirst).then(startFirst).then(reenterStartFirst).then(finish)
    .expect(state.seen.timers == [{ key: First, number: 2 }] and state.seen.ended == Set(1, 3) and invariant)
    .then(elapse).expect(state.seen.heard == [2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-137
  run startKeepsOtherInnerTimerTest = init
    .then(startFirst).then(startFirst).then(reenterStartSecond).then(finish).then(elapse)
    .expect(state.seen.heard == [3, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  run cancelEndsInnerTimerTest = init
    .then(startFirst).then(cancelFirst).then(reenterStartFirst).then(finish)
    .expect(state.seen.timers == [] and state.seen.reserved == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-145
  run cancelThatFindsNothingKeepsInnerTimerTest = init
    .then(startSecond).then(cancelFirst).then(reenterStartFirst).then(finish).then(elapse)
    .expect(state.seen.heard == [1, 2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  run answerIsOfTheQuestionTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(finish)
    .expect(state.answer == Active and state.seen.timers == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:131-149
  run oldMessageIsDiscardedTest = init
    .then(startFirst).then(startFirst).then(elapseMeanwhile).then(finish)
    .expect(compares(state) and state.seen.timers == [{ key: First, number: 2 }] and invariant)
    .then(reenterCancelFirst).then(reenterStartFirst).then(finish)
    .expect(state.phase == Rests and state.seen.heard == [] and state.seen.timers == [{ key: First, number: 3 }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:98-111
  run messageOfAnActiveTimerNeedsNoLookupTest = init
    .then(startSecond).then(askSecond).then(elapseMeanwhile).then(finish)
    .expect(state.phase == Rests and state.answer == Active and state.seen.heard == [1] and invariant)

  // fraktor-added: the negative control breaks the rule that every call returns.
  run mutantReentrantCallHangsTest = init
    .then(startFirst).then(startFirst).then(mutantReentrantCallHangs)
    .expect(not(everyCallReturns(state.seen)))

  // fraktor-added: the negative control leaves two timers under one key, and both are heard.
  run mutantStartKeepsInnerTimerTest = init
    .then(startFirst).then(startFirst).then(reenterStartFirst).then(mutantStartKeepsInnerTimer)
    .expect(not(oneTimerForEachKey(state.seen)))
    .then(elapse).expect(state.seen.heard == [3, 2])

  // fraktor-added: the negative control leaves a timer under the key.
  run mutantCancelKeepsInnerTimerTest = init
    .then(startFirst).then(cancelFirst).then(reenterStartFirst).then(mutantCancelKeepsInnerTimer)
    .expect(not(promiseIsKept(state.seen)))

  // fraktor-added: the negative control answers for the timers that `Eq` left. The contract has no rule for it.
  run mutantAnswerSeesInnerCallsTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(mutantAnswerSeesInnerCalls)
    .expect(state.answer == Inactive and invariant)
}
