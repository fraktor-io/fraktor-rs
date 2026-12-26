// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How the events of async callbacks take their turns in the actor that hosts the stages. Each one
// is a message: it keeps its place in the mailbox, has the whole event limit of the actor, and runs
// the shell of its own stage alone.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:624-663, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:786-868, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1027-1050
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:86-110, stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:204-223
// Differences: none.
module async_input_events_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:970
  pure val EVENT_LIMIT = 3

  // fraktor-added: bound of the messages that wait in one mailbox of the model.
  pure val MAX_WAITING = 3

  // fraktor-added: bound of the interpreter events that one shell has left.
  pure val MAX_LEFT = 6

  // fraktor-added: bound of the messages that the sink gets in one run of the model.
  pure val MAX_ARRIVALS = 4

  // fraktor-added: the two shells of one actor.
  type Shell = ShellA | ShellB

  // fraktor-added: one number for each shell.
  type PerShell = { a: int, b: int }

  // An event of a callback, whose handler causes `events` interpreter events, or the rest of a shell.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:624-663
  type Message = Input({ shell: Shell, events: int }) | ResumeShell(Shell)

  // An element of another island, or an event of a callback of the same stage.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:113-137
  type Arrival = Element | Callback

  // `ran` is what the last turn ran: callbacks and interpreter events. `limit` is what it left.
  // fraktor-added: one record for the actor of two shells, and for the sink behind a boundary.
  type State = {
    mailbox: List[Message],
    left: PerShell,
    ran: PerShell,
    limit: int,
    waiting: List[Arrival],
    sent: List[Arrival],
    seen: List[Arrival],
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | Send({ shell: Shell, events: int })
    | TakeTurn
    | EmitElement
    | SendCallback
    | TakeArrival

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:970-971
  pure val initial: State = {
    mailbox: [],
    left: { a: 0, b: 0 },
    ran: { a: 0, b: 0 },
    limit: EVENT_LIMIT,
    waiting: [],
    sent: [],
    seen: [],
  }

  // fraktor-added: reads the number of `shell`.
  pure def numberOf(numbers: PerShell, shell: Shell): int = match shell {
    | ShellA => numbers.a
    | ShellB => numbers.b
  }

  // fraktor-added: the numbers with `number` for `shell`.
  pure def withNumber(numbers: PerShell, shell: Shell, number: int): PerShell = match shell {
    | ShellA => { ...numbers, a: number }
    | ShellB => { ...numbers, b: number }
  }

  // fraktor-added: the smaller number.
  pure def least(x: int, y: int): int = if (x < y) x else y

  // One batch of `shell` with `quota`, after a callback that took `callbacks` of the limit. A shell
  // with work left goes on in a message of its own, since the limit is spent.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:838-868
  pure def runBatch(s: State, shell: Shell, callbacks: int, quota: int): State = {
    val events = least(quota, s.left.numberOf(shell))
    val rest = s.left.numberOf(shell) - events
    {
      ...s,
      left: s.left.withNumber(shell, rest),
      ran: { a: 0, b: 0 }.withNumber(shell, callbacks + events),
      limit: quota - events,
      mailbox: if (rest > 0) s.mailbox.append(ResumeShell(shell)) else s.mailbox,
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1027-1050
  pure def turn(s: State): State = {
    val budget = EVENT_LIMIT
    val rest = { ...s, mailbox: s.mailbox.tail() }
    match s.mailbox.head() {
      | Input(input) => {
          val caused = rest.left.numberOf(input.shell) + input.events
          runBatch({ ...rest, left: rest.left.withNumber(input.shell, caused) }, input.shell, 1, budget - 1)
        }
      | ResumeShell(shell) => runBatch(rest, shell, 0, budget)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:970-971
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703
  action send(shell: Shell, events: int): bool = all {
    state.mailbox.length() < MAX_WAITING,
    state.left.numberOf(shell) + events <= MAX_LEFT,
    state' = { ...state, mailbox: state.mailbox.append(Input({ shell: shell, events: events })) },
    lastAction' = Send({ shell: shell, events: events }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1050
  action takeTurn: bool = all {
    state.mailbox != [],
    state' = turn(state),
    lastAction' = TakeTurn,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:113-137
  action emitElement: bool = all {
    state.sent.length() < MAX_ARRIVALS,
    state' = { ...state, waiting: state.waiting.append(Element), sent: state.sent.append(Element) },
    lastAction' = EmitElement,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:695-703
  action sendCallback: bool = all {
    state.sent.length() < MAX_ARRIVALS,
    val queued = state.waiting.append(Callback)
    state' = { ...state, waiting: queued, sent: state.sent.append(Callback) },
    lastAction' = SendCallback,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1050
  action takeArrival: bool = all {
    state.waiting != [],
    state' = { ...state, waiting: state.waiting.tail(), seen: state.seen.append(state.waiting.head()) },
    lastAction' = TakeArrival,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet shell = Set(ShellA, ShellB).oneOf()
    nondet events = Set(0, 4).oneOf()
    any { send(shell, events), takeTurn, emitElement, sendCallback, takeArrival }
  }

  // An event runs behind every message that was sent before it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1050
  val keepsPlace: bool = state.seen.concat(state.waiting) == state.sent

  // What a turn ran and what it left make up the whole limit, whatever other turns ran before.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1047-1050
  val fullLimit: bool = lastAction == TakeTurn implies state.ran.a + state.ran.b + state.limit == EVENT_LIMIT

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:786-789
  val ownShellOnly: bool = state.ran.a == 0 or state.ran.b == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:860
  val nothingStrands: bool = and {
    state.left.a > 0 implies state.mailbox.select(m => m == ResumeShell(ShellA)) != [],
    state.left.b > 0 implies state.mailbox.select(m => m == ResumeShell(ShellB)) != [],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:624-663
  val invariant: bool = and { keepsPlace, fullLimit, ownShellOnly, nothingStrands }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:86-110
  run keepsPlaceTest = init
    .then(sendCallback).then(emitElement).then(sendCallback)
    .then(takeArrival).expect(state.seen == [Callback] and invariant)
    .then(takeArrival).expect(state.seen == [Callback, Element] and invariant)
    .then(takeArrival).expect(state.seen == [Callback, Element, Callback] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/AsyncCallbackSpec.scala:204-223
  run fullLimitTest = init
    .then(send(ShellA, 4)).then(send(ShellB, 4)).then(send(ShellA, 0))
    .then(takeTurn).expect(state.ran == { a: 3, b: 0 } and state.limit == 0 and invariant)
    .then(takeTurn).expect(state.ran == { a: 0, b: 3 } and state.limit == 0 and invariant)
    .then(takeTurn).expect(state.ran == { a: 3, b: 0 } and state.left.a == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1027-1050
  run ownShellTest = init
    .then(send(ShellA, 4)).then(send(ShellB, 0))
    .then(takeTurn).expect(state.ran == { a: 3, b: 0 } and state.left.a == 2 and invariant)
    .then(takeTurn).expect(state.ran == { a: 0, b: 1 } and state.left.a == 2 and invariant)
    .then(takeTurn).expect(state.ran == { a: 2, b: 0 } and state.limit == 1 and invariant)
}
