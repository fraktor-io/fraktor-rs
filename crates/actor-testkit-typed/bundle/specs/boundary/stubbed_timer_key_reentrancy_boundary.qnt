// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// The active timers of an actor under the behavior test kit, while the `Eq` of a timer key runs (#3928).
//
// A key is a value of the user, and so is its equality. Whatever a behavior asks of its timers, a lookup of
// the key may call the same timers again before it has an answer. Pekko keeps the timers in an immutable
// `Map` in a variable that no lock guards, so such a call always returns. Here a lock guards the variable,
// and every lookup has to run without it.
//
// One call has up to two lookups, and each of them begins with the map of that moment:
// - `activeTimers.keySet(key)`, `isDefinedAt(key)` or `get(key)` only reads. What `Eq` changes meanwhile
//   stays, and the call goes by the map from before it: the answer, `overriding`, whether a cancel has a timer,
//   and the message that a send action sends.
// - `activeTimers += (key -> effect)` and `activeTimers -= key` write back the map that they were called on
//   with one key changed. So a timer that `Eq` started or cancelled during that lookup is lost from the map,
//   although its effect is recorded.
//
// A start is recorded behind its `+=`, and a cancel ahead of its `-=`. A key that is in the map stays the key
// object of its entry when a start replaces the timer, and a key is equal to itself without `equals`. So the
// send action of a timer runs `Eq` of its key only when another start put that key into the map.
//
// | spec | Rust |
// |---|---|
// | `startFirst`, `startSecond`, `repeatFirst` | `start_single_timer`, `start_timer_with_fixed_delay` in the behavior |
// | `cancelFirst`, `cancelSecond`, `cancelAll` | `TimerScheduler::cancel`, `cancel_all` in the behavior |
// | `askFirst`, `askSecond` | `TimerScheduler::is_timer_active` in the behavior |
// | `sendFirst`, `sendSecond` | `TimerScheduled::send` of the last effect of the key, in the test |
// | `reenter*` | the same calls from `Eq` of a key, which a lookup runs |
// | `finish` | `Eq` answers, and the call goes on until its next lookup or until it returns |
// | `phase` | whether `Eq` runs (`Comparing`), and in which lookup |
// | `records` | the effects that the test reads when the behavior rests |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): each lookup is in flight between any
// two other steps, and `Eq` is a callback that re-enters the timers. A key or a message is never dropped under
// the lock, but `Drop` has no step of its own: it re-enters as `Eq` does. An `Eq` that panics, calls inside
// each other and two threads are covered by tests of the real code.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
// spec: actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/BehaviorTestKitSpec.scala:455-540
// Differences: none in a start, a cancel, a question and a send action. Pekko has no spec for an `equals` that
// uses the timers. The step `cancelAll` is `cancel_all` of fraktor, which shows the timers that are left. It is
// not compared with `cancelAll` of Pekko (line 189), which cancels no timer.
module stubbed_timer_key_reentrancy_rules {
  // fraktor-added: two keys are enough to tell the timer of a key from the others.
  type Key = First | Second

  // The other modes repeat too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:167-179
  type Mode = Single | Repeating

  // `number` counts the starts, and is the message of the timer. The number 0 stands for no timer. `stored` is
  // the number of the start whose key object the map holds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  type Timer = { number: int, stored: int, mode: Mode }

  // `lead` is the key that a lookup compares first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  type Timers = { first: Timer, second: Timer, lead: Key }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:184-207
  type Record = Scheduled({ key: Key, number: int, overriding: bool }) | Cancelled(Key)

  // The last write, until anything else changes the variable: the map that the lookup began with, and the
  // number that it put under one key. The number 0 stands for a removal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-206
  type Write = Unwritten | Wrote({ snapshot: Timers, key: Key, number: int })

  // `sent` are the messages that the actor got from the send actions.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
  type Contract = {
    timers: Timers,
    records: List[Record],
    sent: List[int],
    calls: int,
    returned: int,
    written: Write,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183
  pure def timerOf(timers: Timers, key: Key): Timer = if (key == First) timers.first else timers.second

  // fraktor-added: a helper of the model.
  pure def otherThan(key: Key): Key = if (key == First) Second else First

  // No lock is held while `equals` runs, so a call from inside it comes back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure def everyCallReturns(c: Contract): bool = c.calls == c.returned

  // `+` and `-` change one key of the map that they were called on, and nothing else. A key that is there
  // stays the key of its entry.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-206
  pure def writeKeepsTheSnapshot(c: Contract): bool = match c.written {
    | Unwritten => true
    | Wrote(w) => {
        val latest = timerOf(c.timers, w.key)
        val old = timerOf(w.snapshot, w.key)
        and {
          latest.number == w.number,
          w.number == 0 or old.number == 0 or latest.stored == old.stored,
          timerOf(c.timers, otherThan(w.key)) == timerOf(w.snapshot, otherThan(w.key)),
        }
      }
  }

  // A single timer has left the map when its message is sent, and no later write brings it back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:194-199
  pure def isSpent(c: Contract, timer: Timer): bool =
    timer.mode == Single and c.sent.select(number => number == timer.number).length() > 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:163-209
  pure def contractHolds(c: Contract): bool = and {
    everyCallReturns(c),
    writeKeepsTheSnapshot(c),
    not(isSpent(c, c.timers.first)),
    not(isSpent(c, c.timers.second)),
  }
}

module stubbed_timer_key_reentrancy_boundary {
  import stubbed_timer_key_reentrancy_rules.*

  // fraktor-added: a bound on the timers of one walk.
  pure val MAX_STARTS: int = 6

  // fraktor-added: what the model has in the place of a missing entry.
  pure val NONE: Timer = { number: 0, stored: 0, mode: Single }

  // What `isTimerActive` said last.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  type Answer = NotAsked | Active | Inactive

  // A start has the mode of its timer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Call = Starts(Mode) | Cancels | Asks | Sends

  // `Finds` is `keySet(key)`, `isDefinedAt(key)` or `get(key)`, `Updates` is `+=`, and `Removes` is `-=`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Part = Finds | Updates | Removes

  // `object` is the number of the start that made the key object, or 0 for a cancel and a question. `found`
  // is the number of the timer that the first lookup found, or 0. `before` is the map that the lookup began
  // with.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Lookup = { call: Call, part: Part, key: Key, object: int, found: int, before: Timers }

  // `Hangs` has no way out.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  type Phase = Rests | Comparing(Lookup) | Hangs

  // `next` is the number of the next start.
  // fraktor-added: one record for the contract, the lookup in flight and the last answer.
  type State = { seen: Contract, next: int, phase: Phase, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  pure val initial: State = {
    seen: {
      timers: { first: NONE, second: NONE, lead: First },
      records: [],
      sent: [],
      calls: 0,
      returned: 0,
      written: Unwritten,
    },
    next: 1,
    phase: Rests,
    answer: NotAsked,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-196
  pure def without(timers: Timers, key: Key): Timers = {
    first: if (key == First) NONE else timers.first,
    second: if (key == Second) NONE else timers.second,
    lead: otherThan(key),
  }

  // A new key goes behind the other one. A known key keeps its place, and its key object.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:206
  pure def updated(timers: Timers, key: Key, number: int, mode: Mode): Timers = {
    val old = timerOf(timers, key)
    val timer = { number: number, stored: if (old.number == 0) number else old.stored, mode: mode }
    {
      first: if (key == First) timer else timers.first,
      second: if (key == Second) timer else timers.second,
      lead: if (timerOf(timers, otherThan(key)).number == 0) key else timers.lead,
    }
  }

  // The first comparison decides: a map without a timer has none, and a key object is equal to itself.
  // fraktor-added: whether a lookup runs `Eq`.
  pure def runsEq(timers: Timers, object: int): bool = {
    val lead = timerOf(timers, timers.lead)
    lead.number != 0 and lead.stored != object
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:206-207
  pure def scheduled(key: Key, number: int, found: int): Record =
    Scheduled({ key: key, number: number, overriding: found != 0 })

  // The call has looked its key up for the last time, and writes a map back. `snapshot` is the map that the
  // lookup began with. Behind the write a start is recorded, and a send action sends.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-207
  pure def wrote(s: State, l: Lookup, snapshot: Timers, timers: Timers): State = {
    val number = if (l.part == Updates) l.object else 0
    val records = if (l.part == Updates) s.seen.records.append(scheduled(l.key, number, l.found)) else s.seen.records
    val sent = if (l.call == Sends) s.seen.sent.append(l.found) else s.seen.sent
    val written = Wrote({ snapshot: snapshot, key: l.key, number: number })
    { ...s, phase: Rests, seen: { ...s.seen, timers: timers, records: records, sent: sent, written: written } }
  }

  // `read` is the map that the write goes by. Only a broken step reads another one than the lookup began with.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-207
  pure def writeEnds(s: State, l: Lookup, read: Timers): State = match l.call {
    | Starts(mode) => wrote(s, l, l.before, updated(read, l.key, l.object, mode))
    | _ => wrote(s, l, l.before, without(read, l.key))
  }

  // `+=` or `-=` looks the key up in the map of now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:186-206
  pure def writeBegins(s: State, l: Lookup, part: Part, found: int): State = {
    val lookup = { ...l, part: part, found: found, before: s.seen.timers }
    if (runsEq(s.seen.timers, l.object)) { ...s, phase: Comparing(lookup) }
    else writeEnds(s, lookup, s.seen.timers)
  }

  // The call knows what `read` has under its key.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def findEnds(s: State, l: Lookup, read: Timers): State = {
    val found = timerOf(read, l.key)
    val rests = { ...s, phase: Rests }
    match l.call {
      | Starts(_) => writeBegins(s, l, Updates, found.number)
      | Asks => { ...rests, answer: if (found.number == 0) Inactive else Active }
      | Cancels =>
          if (found.number == 0) rests
          else {
            val recorded = { ...s, seen: { ...s.seen, records: s.seen.records.append(Cancelled(l.key)) } }
            writeBegins(recorded, l, Removes, found.number)
          }
      | Sends =>
          if (found.number == 0) rests
          else if (found.mode == Single) writeBegins(s, l, Removes, found.number)
          else { ...rests, seen: { ...s.seen, sent: s.seen.sent.append(found.number) } }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def begun(s: State, call: Call, key: Key, object: int): State = {
    val lookup = { call: call, part: Finds, key: key, object: object, found: 0, before: s.seen.timers }
    val fresh = { ...s, seen: { ...s.seen, written: Unwritten } }
    if (runsEq(s.seen.timers, object)) { ...fresh, phase: Comparing(lookup) }
    else findEnds(fresh, lookup, s.seen.timers)
  }

  // `Eq` has answered for the lookup `l`, which goes by the map `read`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def finished(s: State, l: Lookup, read: Timers): State =
    if (l.part == Finds) findEnds(s, l, read) else writeEnds(s, l, read)

  // A call from `Eq` runs from its beginning to its end, and works on the variable of now.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  pure def reentered(s: State, call: Call, key: Key, number: int): State = {
    val found = timerOf(s.seen.timers, key).number
    val seen = { ...s.seen, calls: s.seen.calls + 1, returned: s.seen.returned + 1, written: Unwritten }
    match call {
      | Starts(mode) => {
          val timers = updated(s.seen.timers, key, number, mode)
          { ...s, seen: { ...seen, timers: timers, records: s.seen.records.append(scheduled(key, number, found)) } }
        }
      | Cancels =>
          if (found == 0) { ...s, seen: seen }
          else {
            val timers = without(s.seen.timers, key)
            { ...s, seen: { ...seen, timers: timers, records: s.seen.records.append(Cancelled(key)) } }
          }
      | _ => { ...s, seen: seen, answer: if (found == 0) Inactive else Active }
    }
  }

  // fraktor-added: whether `Eq` runs in `part` of a call.
  pure def compares(s: State, part: Part): bool = match s.phase {
    | Comparing(l) => l.part == part
    | _ => false
  }

  // fraktor-added: whether `Eq` runs.
  pure def comparing(s: State): bool = match s.phase {
    | Comparing(_) => true
    | _ => false
  }

  // The number of the start whose effect the test has got last for the key, or 0.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-207
  pure def lastEffect(records: List[Record], key: Key): int =
    records.foldl(0, (number, entry) => match entry {
      | Scheduled(timer) => if (timer.key == key) timer.number else number
      | Cancelled(_) => number
    })

  // fraktor-added: the keys that have a timer, in the order of the map.
  pure def keysOf(timers: Timers): List[Key] =
    [timers.lead, otherThan(timers.lead)].select(key => timerOf(timers, key).number != 0)

  // fraktor-added: takes the number of the next timer.
  pure def counted(s: State): State = { ...s, next: s.next + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:164
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:178-179
  action startFirst: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun(counted(state), Starts(Single), First, state.next),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:178-179
  action startSecond: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun(counted(state), Starts(Single), Second, state.next),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:166-167
  action repeatFirst: bool = all {
    state.phase == Rests,
    state.next <= MAX_STARTS,
    state' = begun(counted(state), Starts(Repeating), First, state.next),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action cancelFirst: bool = all { state.phase == Rests, state' = begun(state, Cancels, First, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action cancelSecond: bool = all { state.phase == Rests, state' = begun(state, Cancels, Second, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action askFirst: bool = all { state.phase == Rests, state' = begun(state, Asks, First, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action askSecond: bool = all { state.phase == Rests, state' = begun(state, Asks, Second, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  action sendFirst: bool = all {
    state.phase == Rests,
    lastEffect(state.seen.records, First) != 0,
    state' = begun(state, Sends, First, lastEffect(state.seen.records, First)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  action sendSecond: bool = all {
    state.phase == Rests,
    lastEffect(state.seen.records, Second) != 0,
    state' = begun(state, Sends, Second, lastEffect(state.seen.records, Second)),
  }

  // Compares no key, and records every timer of the map in its order.
  // fraktor-added: what the test kit does for `cancel_all`.
  action cancelAll: bool = all {
    state.phase == Rests,
    state' = {
      ...state,
      seen: {
        ...state.seen,
        timers: initial.seen.timers,
        records: keysOf(state.seen.timers).foldl(state.seen.records, (records, key) => records.append(Cancelled(key))),
        written: Unwritten,
      },
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  action reenterStartFirst: bool = all {
    comparing(state),
    state.next <= MAX_STARTS,
    state' = reentered(counted(state), Starts(Single), First, state.next),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  action reenterStartSecond: bool = all {
    comparing(state),
    state.next <= MAX_STARTS,
    state' = reentered(counted(state), Starts(Single), Second, state.next),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action reenterCancelFirst: bool = all { comparing(state), state' = reentered(state, Cancels, First, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  action reenterCancelSecond: bool = all { comparing(state), state' = reentered(state, Cancels, Second, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action reenterAskFirst: bool = all { comparing(state), state' = reentered(state, Asks, First, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  action reenterAskSecond: bool = all { comparing(state), state' = reentered(state, Asks, Second, 0) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  action finish: bool = all {
    comparing(state),
    state' = match state.phase {
      | Comparing(l) => finished(state, l, l.before)
      | _ => state
    },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    startFirst, startSecond, repeatFirst, cancelFirst, cancelSecond, askFirst, askSecond, sendFirst, sendSecond,
    cancelAll, reenterStartFirst, reenterStartSecond, reenterCancelFirst, reenterCancelSecond, reenterAskFirst,
    reenterAskSecond, finish,
  }

  // fraktor-added: the one walk of `updateOverwritesInnerChangesTest`.
  action stepUpdateOverwrites: bool = any {
    all { state.next == 1, startSecond },
    all { state.next == 2, startFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), state.seen.returned == 0, reenterStartFirst },
    all { compares(state, Updates), state.seen.returned == 1, reenterCancelSecond },
    all { compares(state, Updates), state.seen.returned == 2, finish },
    all { state.phase == Rests, state.seen.returned == 2, cancelAll },
  }

  // fraktor-added: the one walk of `cancelOverwritesInnerChangesTest`.
  action stepCancelOverwrites: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.records.length() == 1, state.phase == Rests, cancelFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Removes), state.seen.returned == 0, reenterStartSecond },
    all { compares(state, Removes), state.seen.returned == 1, reenterStartFirst },
    all { compares(state, Removes), state.seen.returned == 2, finish },
    all { state.phase == Rests, state.seen.returned == 2, cancelAll },
  }

  // fraktor-added: the one walk of `sendOverwritesInnerChangesTest`.
  action stepSendOverwrites: bool = any {
    all { state.next <= 2, state.phase == Rests, startFirst },
    all { state.next == 3, state.phase == Rests, state.seen.returned == 0, sendFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), finish },
    all { compares(state, Removes), state.seen.returned == 0, reenterStartSecond },
    all { compares(state, Removes), state.seen.returned == 1, finish },
    all { state.phase == Rests, state.seen.returned == 1, cancelAll },
  }

  // fraktor-added: negative control, the lookup holds the lock, so the call waits for itself (#3928).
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

  // fraktor-added: negative control, `+=` puts the key object of the start into the entry.
  action mutantUpdateReplacesTheKey: bool = all {
    compares(state, Updates),
    state' = match state.phase {
      | Comparing(l) => finished(state, l, without(l.before, l.key))
      | _ => state
    },
  }

  // fraktor-added: negative control, a start that is recorded ahead of the last call from `Eq`.
  action mutantStartRecordsAheadOfInner: bool = all {
    compares(state, Updates),
    state.seen.records.length() > 0,
    state' = match state.phase {
      | Comparing(l) => {
          val after = finished(state, l, l.before)
          val old = state.seen.records
          val last = old.length() - 1
          val records = old.slice(0, last).append(after.seen.records[last + 1]).append(old[last])
          { ...after, seen: { ...after.seen, records: records } }
        }
      | _ => state
    },
  }

  // fraktor-added: negative control, a cancel that is recorded behind the last call from `Eq`.
  action mutantCancelRecordsBehindInner: bool = all {
    compares(state, Removes),
    state.seen.records.length() > 1,
    state' = match state.phase {
      | Comparing(l) => {
          val after = finished(state, l, l.before)
          val old = state.seen.records
          val last = old.length() - 1
          val records = old.slice(0, last - 1).append(old[last]).append(old[last - 1])
          { ...after, seen: { ...after.seen, records: records } }
        }
      | _ => state
    },
  }

  // fraktor-added: the one walk of the negative control: start, start, hang.
  action mutantStepReentrantCallHangs: bool = any {
    all { state.next <= 2, startFirst },
    mutantReentrantCallHangs,
  }

  // fraktor-added: the one walk of the negative control: a cancel from `Eq` in `+=` is kept.
  action mutantStepUpdateKeepsInnerChange: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, startSecond },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), state.seen.returned == 0, reenterCancelFirst },
    all { compares(state, Updates), state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a start from `Eq` in `-=` is kept.
  action mutantStepRemovalKeepsInnerChange: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.phase == Rests, cancelFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Removes), state.seen.returned == 0, reenterStartSecond },
    all { compares(state, Removes), state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a question answers for what `Eq` has left.
  action mutantStepAnswerSeesInnerCalls: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.seen.returned == 0, askFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a start overrides nothing, as `Eq` cancelled first.
  action mutantStepStartSeesInnerCalls: bool = any {
    all { state.next <= 2, startFirst },
    all { state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: a send action finds nothing, as `Eq` cancelled first.
  action mutantStepSendSeesInnerCalls: bool = any {
    all { state.next <= 2, state.phase == Rests, startFirst },
    all { state.next == 3, state.phase == Rests, state.seen.returned == 0, sendFirst },
    all { state.seen.records.length() == 1, finish },
    all { state.seen.records.length() == 2, state.seen.returned == 0, reenterCancelFirst },
    all { state.seen.returned == 1, mutantFinishReadsTheMapOfNow },
  }

  // fraktor-added: the one walk of the negative control: the send action of the second start compares nothing.
  action mutantStepUpdateReplacesTheKey: bool = any {
    all { state.next <= 2, state.phase == Rests, startFirst },
    all { compares(state, Finds), finish },
    mutantUpdateReplacesTheKey,
    all { state.next == 3, sendFirst },
  }

  // fraktor-added: the one walk of the negative control: start, start, start in `+=`, record the outer one first.
  action mutantStepStartRecordsAheadOfInner: bool = any {
    all { state.next <= 2, startFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Updates), state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantStartRecordsAheadOfInner },
  }

  // fraktor-added: the one walk of the negative control: start, cancel, start in `-=`, record the cancel last.
  action mutantStepCancelRecordsBehindInner: bool = any {
    all { state.next == 1, startFirst },
    all { state.next == 2, state.phase == Rests, cancelFirst },
    all { compares(state, Finds), finish },
    all { compares(state, Removes), state.seen.returned == 0, reenterStartFirst },
    all { state.seen.returned == 1, mutantCancelRecordsBehindInner },
  }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state.seen)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181-208
  run reentrantCallsReturnTest = init
    .then(startFirst).then(startFirst).then(reenterAskFirst).then(reenterCancelFirst).then(reenterStartFirst)
    .expect(state.seen.returned == 3 and compares(state, Finds) and invariant)
    .then(finish).expect(compares(state, Updates) and state.seen.timers.first.number == 3)
    .then(finish).expect(state.phase == Rests and state.seen.timers.first.number == 2 and invariant)

  // The effects tell of the timer 3 and of the cancelled timer 1, and the map has lost both changes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:204-208
  run updateOverwritesInnerChangesTest = init
    .then(startSecond).then(startFirst).then(finish).then(reenterStartFirst).then(reenterCancelSecond).then(finish)
    .expect(and {
      state.seen.timers.first.number == 2,
      state.seen.timers.second.number == 1,
      state.seen.records.slice(1, 4) == [
        Scheduled({ key: First, number: 3, overriding: false }),
        Cancelled(Second),
        Scheduled({ key: First, number: 2, overriding: false }),
      ],
      invariant,
    })
    .then(cancelAll).expect(state.seen.records.slice(4, 6) == [Cancelled(Second), Cancelled(First)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-187
  run cancelOverwritesInnerChangesTest = init
    .then(startFirst).then(cancelFirst).then(finish).expect(state.seen.records[1] == Cancelled(First))
    .then(reenterStartSecond).then(reenterStartFirst).then(finish)
    .expect(keysOf(state.seen.timers) == [] and state.seen.records.length() == 4 and invariant)
    .then(cancelAll).expect(state.seen.records.length() == 4)

  // The map holds the key of the first start, so the send action of the second one compares it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  run sendOverwritesInnerChangesTest = init
    .then(startFirst).then(startFirst).then(finish).then(finish)
    .expect(state.seen.timers.first == { number: 2, stored: 1, mode: Single })
    .then(sendFirst).then(finish).then(reenterStartSecond).expect(state.seen.sent == [])
    .then(finish).expect(state.seen.sent == [2] and keysOf(state.seen.timers) == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  run sendOfTheFirstStartComparesNothingTest = init
    .then(startFirst).then(sendFirst).expect(state.phase == Rests and state.seen.sent == [1] and invariant)
    .then(sendFirst).expect(state.phase == Rests and state.seen.sent == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:191-202
  run sendOfARepeatingTimerKeepsItTest = init
    .then(startSecond).then(repeatFirst).then(finish).then(finish)
    .then(sendFirst).then(reenterCancelFirst).then(finish)
    .expect(state.seen.sent == [2] and keysOf(state.seen.timers) == [Second] and invariant)

  // The first lookup writes nothing back, so the second one sees what `Eq` has done.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:183-208
  run changesDuringTheFirstLookupStayTest = init
    .then(startFirst).then(cancelSecond).then(reenterStartSecond).then(finish)
    .expect(keysOf(state.seen.timers) == [First, Second] and state.seen.records.length() == 2 and invariant)
    .then(cancelFirst).then(reenterCancelFirst).then(finish).expect(compares(state, Removes))
    .then(finish).expect(state.seen.records.slice(2, 4) == [Cancelled(First), Cancelled(First)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-testkit-typed/src/main/scala/org/apache/pekko/actor/testkit/typed/internal/EffectfulActorContext.scala:181
  run answerIsOfTheQuestionTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(finish)
    .expect(state.answer == Active and keysOf(state.seen.timers) == [] and invariant)

  // fraktor-added: the negative control breaks the rule that every call returns.
  run mutantReentrantCallHangsTest = init
    .then(startFirst).then(startFirst).then(mutantReentrantCallHangs)
    .expect(not(everyCallReturns(state.seen)))

  // fraktor-added: the negative control keeps a change that `+=` overwrites.
  run mutantUpdateKeepsInnerChangeTest = init
    .then(startFirst).then(startSecond).then(finish).then(reenterCancelFirst).then(mutantFinishReadsTheMapOfNow)
    .expect(not(writeKeepsTheSnapshot(state.seen)))

  // fraktor-added: the negative control keeps a change that `-=` overwrites.
  run mutantRemovalKeepsInnerChangeTest = init
    .then(startFirst).then(cancelFirst).then(finish).then(reenterStartSecond).then(mutantFinishReadsTheMapOfNow)
    .expect(not(writeKeepsTheSnapshot(state.seen)))

  // fraktor-added: the negative control gives the entry another key object.
  run mutantUpdateReplacesTheKeyTest = init
    .then(startFirst).then(startFirst).then(finish).then(mutantUpdateReplacesTheKey)
    .expect(not(writeKeepsTheSnapshot(state.seen)))

  // fraktor-added: the negative control goes by what `Eq` left. The contract has no rule for it, the replay finds it.
  run mutantFirstLookupSeesInnerCallsTest = init
    .then(startFirst).then(askFirst).then(reenterCancelFirst).then(mutantFinishReadsTheMapOfNow)
    .expect(state.answer == Inactive and invariant)

  // fraktor-added: the contract has no rule for the order of the effects, the replay finds it.
  run mutantStartRecordsAheadOfInnerTest = init
    .then(startFirst).then(startFirst).then(finish).then(reenterStartFirst).then(mutantStartRecordsAheadOfInner)
    .expect(state.seen.records[2] == Scheduled({ key: First, number: 3, overriding: true }) and invariant)

  // fraktor-added: the contract has no rule for the order of the effects, the replay finds it.
  run mutantCancelRecordsBehindInnerTest = init
    .then(startFirst).then(cancelFirst).then(finish).then(reenterStartFirst).then(mutantCancelRecordsBehindInner)
    .expect(state.seen.records[2] == Cancelled(First) and invariant)
}
