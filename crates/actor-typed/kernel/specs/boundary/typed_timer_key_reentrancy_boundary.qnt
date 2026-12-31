// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The map of the typed timers of one actor, while the `Eq` of a timer key runs (#3916).
//
// A key is a value of the user, and so is its equality. Whatever the actor asks of its timers, the
// lookup of the key may call the same timers again before it has an answer. In Pekko the timers are an
// immutable `Map` in a variable that no lock guards, so such a call always returns. Here a lock guards
// the variable, and every lookup has to run without it.
//
// One call has up to three lookups, and each of them begins with the map of that moment:
// - `timers.get(key)` changes nothing (`Finds`).
// - `timers -= timer.key` writes that map back without the key (`Removes`).
// - `timers = timers.updated(key, timer)` writes that map back with the new timer (`Updates`).
// So a change that `Eq` makes during the second or the third one is lost from the map, and the scheduler
// task of a timer that `Eq` started or cancelled there stays as `Eq` has left it.
//
// | spec | Rust |
// |---|---|
// | `startFirst`, `startSecond` | `TimerScheduler::start_single_timer` in the actor |
// | `cancelFirst`, `cancelSecond` | `TimerScheduler::cancel` in the actor |
// | `askFirst`, `askSecond` | `TimerScheduler::is_timer_active` in the actor |
// | `reenter*` | the same three calls from `Eq` of a key, which a lookup runs |
// | `finish` | `Eq` answers, and the actor goes on until the next lookup or until it rests |
// | `elapse` | the next timer in turn comes due, and its message reaches an actor that rests |
// | `elapseMeanwhile` | it comes due while `Eq` runs, so its message waits in the mailbox |
// | `phase` | whether `Eq` runs (`Comparing`), and in which lookup |
//
// The timer of number `n` comes due at the time `n`. A timer that is compared with itself needs no `Eq`,
// as with `==` of two references.
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): each lookup is in flight
// between any two other steps, and `Eq` is a callback that re-enters the timers. A key or a message is
// never dropped under the lock, but `Drop` has no step of its own: it re-enters as `Eq` does. An `Eq`
// that panics, a repeating timer and `cancel_all` are covered by tests of the real code.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:98-172
// Differences: none. Pekko has no spec for an `equals` that uses the timers.
module typed_timer_key_reentrancy_rules {
  // fraktor-added: two keys are enough to tell the timer of a key from the others.
  type Key = First | Second

  // `number` counts the starts, and is the message of the timer. No timer has the number 0.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:34
  type Timer = { key: Key, number: int }

  // The number under each key, or 0. `lead` is the key that a lookup compares first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  type Timers = { first: int, second: int, lead: Key }

  // The last write, until anything else changes the variable: the map that the lookup began with, and what
  // it put under one key. The number 0 stands for a removal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-153
  type Write = Unwritten | Wrote({ snapshot: Timers, timer: Timer })

  // `reserved` are the timers whose message the scheduler has yet to send, also those that the map has
  // lost. `heard` are the messages that the behavior got.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  type Contract = {
    timers: Timers,
    reserved: Set[Timer],
    heard: Set[int],
    calls: int,
    returned: int,
    written: Write,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:113
  pure def numberOf(timers: Timers, key: Key): int = if (key == First) timers.first else timers.second

  // fraktor-added: a helper of the model.
  pure def otherThan(key: Key): Key = if (key == First) Second else First

  // No lock is held while `equals` runs, so a call from inside it comes back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84
  pure def everyCallReturns(c: Contract): bool = c.calls == c.returned

  // `updated` and `-` change one key of the map that they were called on, and nothing else.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-153
  pure def writeKeepsTheSnapshot(c: Contract): bool = match c.written {
    | Unwritten => true
    | Wrote(w) => and {
        numberOf(c.timers, w.timer.key) == w.timer.number,
        numberOf(c.timers, otherThan(w.timer.key)) == numberOf(w.snapshot, otherThan(w.timer.key)),
      }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:173-177
  pure def noHeardTimerIsActive(c: Contract): bool =
    not(c.timers.first.in(c.heard)) and not(c.timers.second.in(c.heard))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def contractHolds(c: Contract): bool = and {
    everyCallReturns(c),
    writeKeepsTheSnapshot(c),
    noHeardTimerIsActive(c),
  }
}

module typed_timer_key_reentrancy_boundary {
  import typed_timer_key_reentrancy_rules.*

  // fraktor-added: a bound on the timers of one walk.
  pure val MAX_STARTS: int = 5

  // What `isTimerActive` said last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  type Answer = NotAsked | Active | Inactive

  // `Takes` is `interceptTimerMsg`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  type Call = Starts | Cancels | Asks | Takes

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  type Part = Finds | Removes | Updates

  // `wanted` has the key that is looked up, and the number of the timer that the key object belongs to.
  // `own` is the timer that the call starts, or whose message it takes. `before` is the map that the
  // lookup began with.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  type Lookup = { call: Call, part: Part, wanted: Timer, own: Timer, before: Timers }

  // `Hangs` has no way out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  type Phase = Rests | Comparing(Lookup) | Hangs

  // fraktor-added: at most one message of a timer waits for the actor.
  type Mailbox = Empty | Holds(Timer)

  // `next` is the number of the next start, and `now` the last number that has come due.
  // fraktor-added: one record for the contract, the lookup in flight and what the actor saw.
  type State = {
    seen: Contract,
    mailbox: Mailbox,
    next: int,
    now: int,
    phase: Phase,
    answer: Answer,
  }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84-85
  pure val initial: State = {
    seen: {
      timers: { first: 0, second: 0, lead: First },
      reserved: Set(),
      heard: Set(),
      calls: 0,
      returned: 0,
      written: Unwritten,
    },
    mailbox: Empty,
    next: 1,
    now: 0,
    phase: Rests,
    answer: NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:152
  pure def without(timers: Timers, key: Key): Timers = {
    first: if (key == First) 0 else timers.first,
    second: if (key == Second) 0 else timers.second,
    lead: otherThan(key),
  }

  // A new key goes behind the other one, and a known key keeps its place.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:137
  pure def updated(timers: Timers, timer: Timer): Timers = {
    first: if (timer.key == First) timer.number else timers.first,
    second: if (timer.key == Second) timer.number else timers.second,
    lead: if (numberOf(timers, otherThan(timer.key)) == 0) timer.key else timers.lead,
  }

  // The first comparison decides: a map without a timer has none, and a timer is equal to itself.
  // fraktor-added: whether a lookup runs `Eq`.
  pure def runsEq(timers: Timers, wanted: Timer): bool =
    numberOf(timers, timers.lead) != 0 and numberOf(timers, timers.lead) != wanted.number

  // `snapshot` is the map that the lookup began with, and `read` the one that it goes by. Only a broken
  // step has two of them.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:137-152
  pure def wrote(s: State, snapshot: Timers, read: Timers, timer: Timer): State = {
    ...s,
    phase: Rests,
    seen: {
      ...s.seen,
      timers: if (timer.number == 0) without(read, timer.key) else updated(read, timer),
      written: Wrote({ snapshot: snapshot, timer: timer }),
    },
  }

  // The start schedules its timer, and then looks the key up in the map of that moment.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:117-137
  pure def updateBegins(s: State, l: Lookup): State = {
    val scheduled = { ...s, seen: { ...s.seen, reserved: s.seen.reserved.union(Set(l.own)) } }
    if (runsEq(s.seen.timers, l.own))
      { ...scheduled, phase: Comparing({ ...l, part: Updates, wanted: l.own, before: s.seen.timers }) }
    else wrote(scheduled, s.seen.timers, s.seen.timers, l.own)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def removeEnds(s: State, l: Lookup, read: Timers): State = {
    val removed = wrote(s, l.before, read, { key: l.wanted.key, number: 0 })
    match l.call {
      | Starts => updateBegins(removed, l)
      | Takes => { ...removed, seen: { ...removed.seen, heard: s.seen.heard.union(Set(l.own.number)) } }
      | _ => removed
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:150-177
  pure def removeBegins(s: State, l: Lookup, found: Timer): State = {
    val lookup = { ...l, part: Removes, wanted: found, before: s.seen.timers }
    val reserved = if (l.call == Takes) s.seen.reserved else s.seen.reserved.exclude(Set(found))
    val cancelled = { ...s, seen: { ...s.seen, reserved: reserved } }
    if (runsEq(lookup.before, found)) { ...cancelled, phase: Comparing(lookup) }
    else removeEnds(cancelled, lookup, lookup.before)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def findEnds(s: State, l: Lookup, read: Timers): State = {
    val found = { key: l.wanted.key, number: numberOf(read, l.wanted.key) }
    val rests = { ...s, phase: Rests }
    match l.call {
      | Starts => if (found.number == 0) updateBegins(s, l) else removeBegins(s, l, found)
      | Cancels => if (found.number == 0) rests else removeBegins(s, l, found)
      | Asks => { ...rests, answer: if (found.number == 0) Inactive else Active }
      | Takes => if (found.number == l.own.number) removeBegins(s, l, found) else rests
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def begun(s: State, call: Call, own: Timer): State = {
    val lookup = { call: call, part: Finds, wanted: own, own: own, before: s.seen.timers }
    val fresh = { ...s, seen: { ...s.seen, written: Unwritten } }
    if (runsEq(lookup.before, own)) { ...fresh, phase: Comparing(lookup) } else findEnds(fresh, lookup, lookup.before)
  }

  // An actor that rests takes the message that waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:162-187
  pure def drained(s: State): State = match s.mailbox {
    | Empty => s
    | Holds(message) => if (s.phase == Rests) begun({ ...s, mailbox: Empty }, Takes, message) else s
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  pure def finished(s: State, l: Lookup, read: Timers): State = drained(match l.part {
    | Finds => findEnds(s, l, read)
    | Removes => removeEnds(s, l, read)
    | Updates => wrote(s, l.before, read, l.own)
  })

  // fraktor-added: whether `Eq` runs in `part` of a call.
  pure def compares(s: State, part: Part): bool = match s.phase {
    | Comparing(l) => l.part == part
    | _ => false
  }

  // fraktor-added: whether `Eq` runs.
  pure def comparing(s: State): bool = compares(s, Finds) or compares(s, Removes) or compares(s, Updates)

  // The call from `Eq` runs from its beginning to its end, and works on the variable of now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  pure def reentered(s: State, call: Call, own: Timer): State = {
    val now = s.seen.timers
    val found = { key: own.key, number: numberOf(now, own.key) }
    val left = if (found.number == 0) now else without(now, own.key)
    val seen = { ...s.seen, calls: s.seen.calls + 1, returned: s.seen.returned + 1, written: Unwritten }
    match call {
      | Starts => {
          val reserved = s.seen.reserved.exclude(Set(found)).union(Set(own))
          { ...s, seen: { ...seen, timers: updated(left, own), reserved: reserved } }
        }
      | Cancels => { ...s, seen: { ...seen, timers: left, reserved: s.seen.reserved.exclude(Set(found)) } }
      | _ => { ...s, seen: seen, answer: if (found.number == 0) Inactive else Active }
    }
  }

  // The scheduler sends the message of the timer that comes due next, unless it was cancelled.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-134
  pure def sent(s: State): State = {
    val first = { key: First, number: s.now + 1 }
    val second = { key: Second, number: s.now + 1 }
    {
      ...s,
      now: s.now + 1,
      mailbox: if (first.in(s.seen.reserved)) Holds(first) else if (second.in(s.seen.reserved)) Holds(second) else Empty,
      seen: { ...s.seen, reserved: s.seen.reserved.exclude(Set(first, second)) },
    }
  }

  // fraktor-added: whether the timer of a start still has no due time.
  pure def isUnscheduled(s: State): bool = match s.phase {
    | Comparing(l) => l.call == Starts and l.part != Updates
    | _ => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:84-85
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action startFirst: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun({ ...state, next: state.next + 1 }, Starts, { key: First, number: state.next }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action startSecond: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun({ ...state, next: state.next + 1 }, Starts, { key: Second, number: state.next }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  action cancelFirst: bool = all {
    state.phase == Rests,
    state' = begun(state, Cancels, { key: First, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  action cancelSecond: bool = all {
    state.phase == Rests,
    state' = begun(state, Cancels, { key: Second, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action askFirst: bool = all {
    state.phase == Rests,
    state' = begun(state, Asks, { key: First, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action askSecond: bool = all {
    state.phase == Rests,
    state' = begun(state, Asks, { key: Second, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action reenterStartFirst: bool = all {
    comparing(state),
    state.next <= MAX_STARTS,
    state' = reentered({ ...state, next: state.next + 1 }, Starts, { key: First, number: state.next }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-138
  action reenterStartSecond: bool = all {
    comparing(state),
    state.next <= MAX_STARTS,
    state' = reentered({ ...state, next: state.next + 1 }, Starts, { key: Second, number: state.next }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  action reenterCancelFirst: bool = all {
    comparing(state),
    state' = reentered(state, Cancels, { key: First, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  action reenterCancelSecond: bool = all {
    comparing(state),
    state' = reentered(state, Cancels, { key: Second, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action reenterAskFirst: bool = all {
    comparing(state),
    state' = reentered(state, Asks, { key: First, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  action reenterAskSecond: bool = all {
    comparing(state),
    state' = reentered(state, Asks, { key: Second, number: 0 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  action finish: bool = all {
    comparing(state),
    state' = match state.phase {
      | Comparing(l) => finished(state, l, l.before)
      | _ => state
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-134
  action elapse: bool = all {
    state.phase == Rests,
    state.now + 1 < state.next,
    state' = drained(sent(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:124-134
  action elapseMeanwhile: bool = all {
    comparing(state),
    not(isUnscheduled(state)),
    state.mailbox == Empty,
    state.now + 1 < state.next,
    state' = sent(state),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startFirst, startSecond, cancelFirst, cancelSecond, askFirst, askSecond,
    reenterStartFirst, reenterStartSecond, reenterCancelFirst, reenterCancelSecond, reenterAskFirst, reenterAskSecond,
    finish, elapse, elapseMeanwhile,
  }

  // fraktor-added: the one walk of `updateOverwritesInnerChangesTest`.
  action stepUpdateOverwrites: bool = any {
    all { state.next == 1, startSecond },
    all { state.next == 2, startFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), state.seen.returned == 0, reenterStartFirst },
    all { compares(state, Updates), state.seen.returned == 1, reenterCancelSecond },
    all { not(compares(state, Finds)), state.seen.returned == 2, finish },
    all { state.seen.returned == 2, elapse },
  }

  // fraktor-added: the one walk of `takenMessageOverwritesInnerChangesTest`.
  action stepTakenMessageOverwrites: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.phase == Rests, startSecond },
    all { state.next == 3, reenterStartFirst },
    all { state.next == 4, not(compares(state, Removes)), finish },
    all { state.next == 4, state.seen.returned == 1, elapse },
    all { compares(state, Removes), state.seen.returned == 1, reenterCancelFirst },
    all { compares(state, Removes), state.seen.returned == 2, finish },
  }

  // fraktor-added: negative control, the lookup holds the lock, so the call waits for itself (#3916).
  action mutantReentrantCallHangs: bool = all {
    comparing(state),
    state' = { ...state, phase: Hangs, seen: { ...state.seen, calls: state.seen.calls + 1 } },
  }

  // fraktor-added: negative control, a lookup that goes by the map of its end.
  action mutantFinishReadsTheMapOfNow: bool = all {
    comparing(state),
    state' = match state.phase {
      | Comparing(l) => finished(state, l, state.seen.timers)
      | _ => state
    },
  }

  // fraktor-added: the one walk of the negative control: two starts, hang.
  action mutantStepReentrantCallHangs: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, startSecond },
    mutantReentrantCallHangs,
  }

  // fraktor-added: the one walk of the negative control: a cancel from `Eq` in `updated` is kept.
  action mutantStepUpdateKeepsInnerChange: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, startSecond },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), state.seen.returned == 0, reenterCancelFirst },
    all { compares(state, Updates), state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a start from `Eq` in `timers -= key` is kept.
  action mutantStepRemovalKeepsInnerChange: bool = any {
    all { state.next == 1, startSecond },
    all { state.next == 2, state.seen.returned == 0, startFirst },
    all { state.next == 3, cancelFirst },
    all { not(compares(state, Removes)), finish },
    all { compares(state, Removes), state.next == 3, reenterCancelSecond },
    all { compares(state, Removes), state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a question answers for what `Eq` has left.
  action mutantStepAnswerSeesInnerCalls: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.returned == 0, askFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state.seen)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-187
  run reentrantCallsReturnTest = init
    .then(startSecond).then(startFirst).then(reenterAskFirst).then(reenterCancelFirst).then(reenterStartFirst)
    .expect(state.seen.returned == 3 and compares(state, Finds) and invariant)
    .then(finish).expect(compares(state, Updates) and state.seen.timers == { first: 3, second: 1, lead: Second })
    .then(finish).expect(state.phase == Rests and state.seen.timers == { first: 2, second: 1, lead: Second } and invariant)

  // The timer 3 is lost from the map with its task, and the timer 1 is active without one.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:136-137
  run updateOverwritesInnerChangesTest = init
    .then(startSecond).then(startFirst).then(finish).then(reenterStartFirst).then(reenterCancelSecond).then(finish)
    .expect(state.seen.timers == { first: 2, second: 1, lead: Second } and invariant)
    .expect(state.seen.reserved == Set({ key: First, number: 2 }, { key: First, number: 3 }))
    .then(elapse).then(elapse).expect(compares(state, Finds))
    .then(finish).then(finish).expect(state.seen.heard == Set(2) and invariant)
    .then(elapse).then(finish)
    .expect(state.seen.heard == Set(2) and state.seen.timers == { first: 0, second: 1, lead: Second } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:143-153
  run removalOverwritesInnerChangesTest = init
    .then(startSecond).then(startFirst).then(finish).then(finish)
    .then(cancelFirst).then(finish).expect(compares(state, Removes))
    .then(reenterStartFirst).then(reenterCancelSecond).then(finish)
    .expect(state.seen.timers == { first: 0, second: 1, lead: Second } and invariant)
    .expect(state.seen.reserved == Set({ key: First, number: 3 }))

  // The first lookup writes nothing back, so the second one sees what `Eq` has done.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:112-153
  run changesDuringTheFirstLookupStayTest = init
    .then(startFirst).then(cancelSecond).then(reenterStartSecond).then(finish)
    .expect(state.seen.timers == { first: 1, second: 2, lead: First } and invariant)
    .then(cancelFirst).then(reenterStartSecond).then(finish)
    .expect(state.seen.timers == { first: 0, second: 3, lead: Second } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:140-141
  run answerIsOfTheQuestionTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(finish)
    .expect(state.answer == Active and state.seen.timers.first == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/TimerSpec.scala:131-149
  run oldMessageIsDiscardedTest = init
    .then(startFirst).then(askFirst).then(elapseMeanwhile).then(reenterStartFirst).then(finish)
    .expect(compares(state, Finds))
    .then(finish).expect(state.phase == Rests and state.seen.heard == Set() and state.seen.timers.first == 2 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/TimerSchedulerImpl.scala:173-177
  run takenMessageOverwritesInnerChangesTest = init
    .then(startFirst).then(startSecond).then(reenterStartFirst).then(finish).then(finish)
    .expect(state.seen.timers == { first: 3, second: 2, lead: First })
    .then(elapse).then(elapse).then(finish).expect(compares(state, Removes))
    .then(reenterCancelFirst).then(finish)
    .expect(state.seen.heard == Set(2) and state.seen.timers == { first: 3, second: 0, lead: First } and invariant)

  // fraktor-added: the negative control breaks the rule that every call returns.
  run mutantReentrantCallHangsTest = init
    .then(startFirst).then(startSecond).then(mutantReentrantCallHangs)
    .expect(not(everyCallReturns(state.seen)))

  // fraktor-added: the negative control keeps a change that `updated` overwrites.
  run mutantUpdateKeepsInnerChangeTest = init
    .then(startFirst).then(startSecond).then(finish).then(reenterCancelFirst).then(mutantFinishReadsTheMapOfNow)
    .expect(not(writeKeepsTheSnapshot(state.seen)) and state.seen.timers == { first: 0, second: 2, lead: Second })

  // fraktor-added: the negative control keeps a change that `timers -= key` overwrites.
  run mutantRemovalKeepsInnerChangeTest = init
    .then(startSecond).then(startFirst).then(finish).then(finish).then(cancelFirst).then(finish)
    .then(reenterCancelSecond).then(mutantFinishReadsTheMapOfNow)
    .expect(not(writeKeepsTheSnapshot(state.seen)) and state.seen.timers.second == 0)

  // fraktor-added: the negative control answers for the timers that `Eq` left. The contract has no rule for it.
  run mutantAnswerSeesInnerCallsTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(mutantFinishReadsTheMapOfNow)
    .expect(state.answer == Inactive and invariant)
}
