// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The active timers of an actor under the behavior test kit, while the `Eq` of a timer key runs (#3928).
//
// A key is a value of the user, and so is its equality. Whatever a behavior asks of its timers, the lookup
// of the key may call the same timers again before it has an answer. Pekko looks a key up in an immutable
// `Map` that no lock guards, so such a call always returns. Here a lock guards the table, and the lookup has
// to run without it.
//
// Chosen order. A lookup sees the timers as they were when it began, as `activeTimers.keySet(key)` does. What
// `Eq` changes meanwhile happens before the call that is looking the key up, and is recorded before it:
// - A start replaces the timer that the key names when the start ends its lookup, also one that `Eq` started
//   (`+=`). It overrides only what the lookup found.
// - A cancel that found a timer is recorded and leaves none under the key, also none that `Eq` started (`-=`).
//   One that found none changes and records nothing.
// - A question answers for the timers when it was asked (`isDefinedAt`).
// - The send action of a `TimerScheduled` sends the message that it found, also when `Eq` has cancelled that
//   timer. If it found a single timer, it leaves none under the key.
//
// | spec | Rust |
// |---|---|
// | `startFirst`, `startSecond`, `repeatFirst` | `start_single_timer`, `start_timer_with_fixed_delay` in the behavior |
// | `cancelFirst`, `cancelSecond`, `cancelAll` | `TimerScheduler::cancel`, `cancel_all` in the behavior |
// | `askFirst`, `askSecond` | `TimerScheduler::is_timer_active` in the behavior |
// | `sendFirst`, `sendSecond` | `TimerScheduled::send` of the last effect of the key, in the test |
// | `reenter*` | the same calls from `Eq` of a key, which the lookup runs |
// | `finish` | `Eq` answers, and the call returns |
// | `phase` | whether `Eq` runs (`Comparing`) inside the call that `call` names |
// | `records` | the effects that the test reads when the behavior rests |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): the lookup is in flight between any
// two other steps, and `Eq` is a callback that re-enters the timers. A key or a message is never dropped under
// the lock, but `Drop` has no step of its own: it re-enters as `Eq` does. An `Eq` that panics, calls inside
// each other and two threads are covered by tests of the real code.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:455-540
// Differences: Pekko has no spec for an `equals` that uses the timers. Its `+=` and `-=` run `equals` once more
// and then write back the map that they read before, so a change that `equals` makes in that second lookup is
// lost although its effect is recorded. Here one lookup is enough, and the change stays.
module stubbed_timer_key_reentrancy_rules {
  // fraktor-added: two keys are enough to tell the timer of a key from the others.
  type Key = First | Second

  // The other modes repeat too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:167-179
  type Mode = Single | Repeating

  // `number` counts the starts, and is the message of the timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  type Timer = { key: Key, number: int, mode: Mode }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:184-207
  type Record = Scheduled({ key: Key, number: int, overriding: bool }) | Cancelled(Key)

  // What the call that ended last has promised, until another call changes the timers. `Nothing` also stands
  // for a cancel without a timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Promise = Nothing | Started(Timer) | Ended(Key)

  // `sent` are the messages that the actor got from the send actions.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
  type Contract = {
    timers: List[Timer],
    records: List[Record],
    sent: List[int],
    calls: int,
    returned: int,
    promise: Promise,
  }

  // fraktor-added: a helper of the model.
  pure def under(timers: List[Timer], key: Key): List[Timer] = timers.select(timer => timer.key == key)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183
  pure def names(timers: List[Timer], key: Key): bool = under(timers, key).length() > 0

  // The number of the timer that the last record of the key started, or 0.
  // fraktor-added: a helper of the model.
  pure def lastStarted(records: List[Record], key: Key): int =
    records.foldl(0, (number, entry) => match entry {
      | Scheduled(timer) => if (timer.key == key) timer.number else number
      | Cancelled(ended) => if (ended == key) 0 else number
    })

  // The table is a map.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure def oneTimerForEachKey(c: Contract): bool =
    Set(First, Second).forall(key => under(c.timers, key).length() <= 1)

  // Whoever reads the effects in their order knows which timer a key names.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-208
  pure def recordsTellTheTimers(c: Contract): bool =
    c.timers.select(timer => lastStarted(c.records, timer.key) != timer.number).length() == 0

  // No lock is held while `equals` runs, so a call from inside it comes back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure def everyCallReturns(c: Contract): bool = c.calls == c.returned

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def promiseIsKept(c: Contract): bool = match c.promise {
    | Nothing => true
    | Started(timer) => c.timers.select(other => other == timer).length() == 1
    | Ended(key) => not(names(c.timers, key))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
  pure def contractHolds(c: Contract): bool = and {
    oneTimerForEachKey(c),
    recordsTellTheTimers(c),
    everyCallReturns(c),
    promiseIsKept(c),
  }
}

module stubbed_timer_key_reentrancy_boundary {
  import stubbed_timer_key_reentrancy_rules.*

  // fraktor-added: a bound on the timers of one walk.
  pure val MAX_STARTS: int = 6

  // What `isTimerActive` said last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  type Answer = NotAsked | Active | Inactive

  // What looks a key up. A start has the number and the mode of its timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Call = Starts({ number: int, mode: Mode }) | Cancels | Asks | Sends

  // `before` are the timers when the lookup began. `Hangs` has no way out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Phase = Rests | Comparing({ call: Call, key: Key, before: List[Timer] }) | Hangs

  // fraktor-added: one record for the contract, the lookup in flight and the last answer.
  type State = { seen: Contract, next: int, phase: Phase, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure val initial: State = {
    seen: { timers: [], records: [], sent: [], calls: 0, returned: 0, promise: Nothing },
    next: 1,
    phase: Rests,
    answer: NotAsked,
  }

  // A key that is there keeps its place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:206
  pure def updated(timers: List[Timer], latest: Timer): List[Timer] = {
    val replaced = timers.foldl([], (kept, timer) => kept.append(if (timer.key == latest.key) latest else timer))
    if (names(timers, latest.key)) replaced else timers.append(latest)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-196
  pure def without(timers: List[Timer], key: Key): List[Timer] = timers.select(timer => timer.key != key)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  pure def started(c: Contract, timer: Timer, overriding: bool): Contract = {
    ...c,
    timers: updated(c.timers, timer),
    records: c.records.append(Scheduled({ key: timer.key, number: timer.number, overriding: overriding })),
    promise: Started(timer),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  pure def cancelled(c: Contract, key: Key): Contract =
    { ...c, timers: without(c.timers, key), records: c.records.append(Cancelled(key)), promise: Ended(key) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  pure def sent(c: Contract, timer: Timer): Contract = {
    val after = { ...c, sent: c.sent.append(timer.number) }
    match timer.mode {
      | Single => { ...after, timers: without(c.timers, timer.key), promise: Ended(timer.key) }
      | Repeating => { ...after, promise: Nothing }
    }
  }

  // `call` has found out what `before` has under `key`, and changes the timers of now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def done(s: State, call: Call, key: Key, before: List[Timer]): State = {
    val found = names(before, key)
    val quiet = { ...s.seen, promise: Nothing }
    match call {
      | Starts(timer) =>
          { ...s, seen: started(s.seen, { key: key, number: timer.number, mode: timer.mode }, found) }
      | Cancels => { ...s, seen: if (found) cancelled(s.seen, key) else quiet }
      | Asks => { ...s, answer: if (found) Active else Inactive, seen: quiet }
      | Sends => { ...s, seen: if (found) sent(s.seen, under(before, key).head()) else quiet }
    }
  }

  // A table without a timer has no key to compare with.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure def begun(s: State, call: Call, key: Key): State =
    if (s.seen.timers.length() == 0) done(s, call, key, [])
    else {
      ...s,
      seen: { ...s.seen, promise: Nothing },
      phase: Comparing({ call: call, key: key, before: s.seen.timers }),
    }

  // A call that `Eq` makes returns before `Eq` does.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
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
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def finished(s: State, finishing: (State, Call, Key, List[Timer]) => State): State = match s.phase {
    | Comparing(lookup) => finishing({ ...s, phase: Rests }, lookup.call, lookup.key, lookup.before)
    | _ => s
  }

  // The timer that `Eq` started under the key stays beside the one of the start.
  // fraktor-added: the table after a change of the entry that the lookup found.
  pure def doneBesideInner(s: State, call: Call, key: Key, before: List[Timer]): State = {
    val after = done(s, call, key, before)
    val inner = s.seen.timers.select(timer => timer.key == key and before.select(old => old == timer).length() == 0)
    { ...after, seen: { ...after.seen, timers: after.seen.timers.concat(inner) } }
  }

  // The call looks the key up again when `Eq` has answered.
  // fraktor-added: the lookup in the table of now.
  pure def doneAfterwards(s: State, call: Call, key: Key, before: List[Timer]): State =
    done(s, call, key, s.seen.timers)

  // The call is recorded when it begins, ahead of the last call of `Eq`.
  // fraktor-added: the effects in the order in which the calls began.
  pure def doneAheadOfInner(s: State, call: Call, key: Key, before: List[Timer]): State = {
    val after = done(s, call, key, before)
    val old = s.seen.records
    val last = old.length() - 1
    val records = old.slice(0, last).append(after.seen.records[last + 1]).append(old[last])
    { ...after, seen: { ...after.seen, records: records } }
  }

  // fraktor-added: the guard of a start.
  pure def mayStart(s: State): bool = s.next <= MAX_STARTS

  // fraktor-added: takes the number of the next timer.
  pure def counted(s: State): State = { ...s, next: s.next + 1 }

  // The test has the effect of a start of the key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-207
  pure def hasEffect(s: State, key: Key): bool =
    s.seen.records.select(entry => match entry {
      | Scheduled(timer) => timer.key == key
      | Cancelled(_) => false
    }).length() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:178-179
  action startFirst: bool = all {
    state.phase == Rests,
    mayStart(state),
    state' = begun(counted(state), Starts({ number: state.next, mode: Single }), First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:178-179
  action startSecond: bool = all {
    state.phase == Rests,
    mayStart(state),
    state' = begun(counted(state), Starts({ number: state.next, mode: Single }), Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:166-167
  action repeatFirst: bool = all {
    state.phase == Rests,
    mayStart(state),
    state' = begun(counted(state), Starts({ number: state.next, mode: Repeating }), First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action cancelFirst: bool = all { state.phase == Rests, state' = begun(state, Cancels, First) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action cancelSecond: bool = all { state.phase == Rests, state' = begun(state, Cancels, Second) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action askFirst: bool = all { state.phase == Rests, state' = begun(state, Asks, First) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action askSecond: bool = all { state.phase == Rests, state' = begun(state, Asks, Second) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  action sendFirst: bool = all {
    state.phase == Rests,
    hasEffect(state, First),
    state' = begun(state, Sends, First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  action sendSecond: bool = all {
    state.phase == Rests,
    hasEffect(state, Second),
    state' = begun(state, Sends, Second),
  }

  // Compares no key, and records every timer of the table in its order, so no second one stays unseen.
  // fraktor-added: what the test kit does for `cancel_all`.
  action cancelAll: bool = all {
    state.phase == Rests,
    state' = {
      ...state,
      seen: {
        ...state.seen,
        timers: [],
        records: state.seen.timers.foldl(state.seen.records, (records, timer) => records.append(Cancelled(timer.key))),
        promise: Nothing,
      },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  action reenterStartFirst: bool = all {
    compares(state),
    mayStart(state),
    state' = reentered(counted(state), Starts({ number: state.next, mode: Single }), First),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  action reenterStartSecond: bool = all {
    compares(state),
    mayStart(state),
    state' = reentered(counted(state), Starts({ number: state.next, mode: Single }), Second),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action reenterCancelFirst: bool = all { compares(state), state' = reentered(state, Cancels, First) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action reenterCancelSecond: bool = all { compares(state), state' = reentered(state, Cancels, Second) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action reenterAskFirst: bool = all { compares(state), state' = reentered(state, Asks, First) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action reenterAskSecond: bool = all { compares(state), state' = reentered(state, Asks, Second) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  action finish: bool = all { compares(state), state' = finished(state, done) }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startFirst, startSecond, repeatFirst, cancelFirst, cancelSecond, askFirst, askSecond, sendFirst, sendSecond,
    cancelAll, reenterStartFirst, reenterStartSecond, reenterCancelFirst, reenterCancelSecond, reenterAskFirst,
    reenterAskSecond, finish,
  }

  // fraktor-added: negative control, the lookup holds the lock, so the call waits for itself (#3928).
  action mutantReentrantCallHangs: bool = all {
    compares(state),
    state' = { ...state, phase: Hangs, seen: { ...state.seen, calls: state.seen.calls + 1 } },
  }

  // fraktor-added: negative control, a call that changes only the entry that it found.
  action mutantKeepsInnerTimer: bool = all { compares(state), state' = finished(state, doneBesideInner) }

  // fraktor-added: negative control, a call that looks at the timers that `Eq` left.
  action mutantLooksAgain: bool = all { compares(state), state' = finished(state, doneAfterwards) }

  // fraktor-added: negative control, a call that is recorded before the call of `Eq`.
  action mutantRecordsAheadOfInner: bool = all {
    compares(state),
    state.seen.records.length() > 0,
    state' = finished(state, doneAheadOfInner),
  }

  // fraktor-added: the one walk of the negative control: start, start, hang.
  action mutantStepReentrantCallHangs: bool = any {
    all { state.next <= 2, startFirst },
    mutantReentrantCallHangs,
  }

  // fraktor-added: the one walk of the negative control: start, start, start in `Eq`, keep both, cancel all.
  action mutantStepStartKeepsInnerTimer: bool = any {
    all { state.next <= 2, startFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantKeepsInnerTimer },
    all { state.next > 3, cancelAll },
  }

  // fraktor-added: the one walk of the negative control: start, cancel, start in `Eq`, keep it.
  action mutantStepCancelKeepsInnerTimer: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, cancelFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantKeepsInnerTimer },
  }

  // fraktor-added: the one walk of the negative control: start, send, start in `Eq`, keep it.
  action mutantStepSendKeepsInnerTimer: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, sendFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantKeepsInnerTimer },
  }

  // fraktor-added: the one walk of the negative control: start, send, cancel in `Eq`, find nothing to send.
  action mutantStepSendLooksAgain: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.returned == 0, sendFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantLooksAgain },
  }

  // fraktor-added: the one walk of the negative control: start, start, cancel in `Eq`, override nothing.
  action mutantStepStartLooksAgain: bool = any {
    all { state.next <= 2, startFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantLooksAgain },
  }

  // fraktor-added: the one walk of the negative control: start, ask, cancel in `Eq`, answer for what is left.
  action mutantStepAnswerLooksAgain: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.returned == 0, askFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantLooksAgain },
  }

  // fraktor-added: the one walk of the negative control: start, start, start in `Eq`, record the outer one first.
  action mutantStepRecordsAheadOfInner: bool = any {
    all { state.next <= 2, startFirst },
    all { state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantRecordsAheadOfInner },
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state.seen)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  run reentrantCallsReturnTest = init
    .then(startFirst).then(startFirst).then(reenterAskFirst).then(reenterCancelFirst).then(reenterStartFirst)
    .expect(state.seen.returned == 3 and compares(state) and invariant)
    .then(finish)
    .expect(state.phase == Rests and state.seen.timers == [{ key: First, number: 2, mode: Single }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  run startReplacesInnerTimerTest = init
    .then(startSecond).then(startFirst).then(reenterStartFirst).then(finish)
    .expect(and {
      state.seen.timers == [{ key: Second, number: 1, mode: Single }, { key: First, number: 2, mode: Single }],
      state.seen.records[1] == Scheduled({ key: First, number: 3, overriding: false }),
      state.seen.records[2] == Scheduled({ key: First, number: 2, overriding: false }),
      invariant,
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  run startKeepsOtherInnerTimerTest = init
    .then(startFirst).then(startFirst).then(reenterStartSecond).then(finish).then(cancelAll)
    .expect(state.seen.records.slice(3, 5) == [Cancelled(First), Cancelled(Second)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  run cancelEndsInnerTimerTest = init
    .then(startFirst).then(cancelFirst).then(reenterStartFirst).then(finish)
    .expect(state.seen.timers == [] and state.seen.records[2] == Cancelled(First) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  run cancelIsRecordedAfterInnerCancelTest = init
    .then(startFirst).then(cancelFirst).then(reenterCancelFirst).then(finish)
    .expect(state.seen.records.slice(1, 3) == [Cancelled(First), Cancelled(First)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183
  run cancelThatFindsNothingKeepsInnerTimerTest = init
    .then(startSecond).then(cancelFirst).then(reenterStartFirst).then(finish)
    .expect(names(state.seen.timers, First) and state.seen.records.length() == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  run answerIsOfTheQuestionTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(finish)
    .expect(state.answer == Active and state.seen.timers == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  run sendEndsInnerTimerTest = init
    .then(startFirst).then(sendFirst).then(reenterStartFirst).then(finish)
    .expect(state.seen.sent == [1] and state.seen.timers == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  run sendOfARepeatingTimerKeepsInnerTimerTest = init
    .then(repeatFirst).then(sendFirst).then(reenterStartFirst).then(finish)
    .expect(state.seen.sent == [1] and state.seen.timers == [{ key: First, number: 2, mode: Single }] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:192-199
  run sendAfterInnerCancelTest = init
    .then(startFirst).then(sendFirst).then(reenterCancelFirst).then(finish)
    .expect(state.seen.sent == [1] and invariant)

  // fraktor-added: the negative control breaks the rule that every call returns.
  run mutantReentrantCallHangsTest = init
    .then(startFirst).then(startFirst).then(mutantReentrantCallHangs)
    .expect(not(everyCallReturns(state.seen)))

  // fraktor-added: the negative control leaves two timers under one key.
  run mutantStartKeepsInnerTimerTest = init
    .then(startFirst).then(startFirst).then(reenterStartFirst).then(mutantKeepsInnerTimer)
    .expect(not(oneTimerForEachKey(state.seen)))

  // fraktor-added: the negative control leaves a timer under the key.
  run mutantCancelKeepsInnerTimerTest = init
    .then(startFirst).then(cancelFirst).then(reenterStartFirst).then(mutantKeepsInnerTimer)
    .expect(not(promiseIsKept(state.seen)))

  // fraktor-added: the negative control leaves a timer under the key.
  run mutantSendKeepsInnerTimerTest = init
    .then(startFirst).then(sendFirst).then(reenterStartFirst).then(mutantKeepsInnerTimer)
    .expect(not(promiseIsKept(state.seen)))

  // fraktor-added: the negative control sends nothing. The contract has no rule for it, the replay finds it.
  run mutantSendLooksAgainTest = init
    .then(startFirst).then(sendFirst).then(reenterCancelFirst).then(mutantLooksAgain)
    .expect(state.seen.sent == [] and invariant)

  // fraktor-added: the negative control overrides nothing. The contract has no rule for it, the replay finds it.
  run mutantStartLooksAgainTest = init
    .then(startFirst).then(startFirst).then(reenterCancelFirst).then(mutantLooksAgain)
    .expect(state.seen.records[2] == Scheduled({ key: First, number: 2, overriding: false }) and invariant)

  // fraktor-added: the negative control answers for the timers that `Eq` left. The replay finds it.
  run mutantAnswerLooksAgainTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(mutantLooksAgain)
    .expect(state.answer == Inactive and invariant)

  // fraktor-added: the last effect of the key names a timer that has ended.
  run mutantRecordsAheadOfInnerTest = init
    .then(startFirst).then(startFirst).then(reenterStartFirst).then(mutantRecordsAheadOfInner)
    .expect(not(recordsTellTheTimers(state.seen)))
}
