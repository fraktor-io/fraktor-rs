// spec-kind: interface

// What the user of a persistent actor can rely on while it writes events, and what a journal sees of it.
//
// Pekko v2.0.0 (commit 9fbd2283b1cf701c90a1223bf621942c191db61f). Scala paths are below
// persistence/src/main/scala/org/apache/pekko/persistence/, test paths below the same package of
// src/test, documentation paths below docs/src/main/paradox/. "Code only" marks what the code does and
// no document promises. "On the jar" marks what was also seen on the published jar of 2.0.0.
//
// What a journal and a snapshot store have to do when they are called is stated in
// persistence_plugin_contract.qnt, and the recovery and the snapshots in
// persistence_recovery_contract.qnt. Together they say that an event whose handler ran comes back: the
// handler runs only after the journal said "stored" (here), the journal says so only when a replay shows
// the event (plugin), and the actor is given all that a replay shows (recovery).
//
// What another model imports: the module `persistence_write_rules`, and nothing else.
//
//   import persistence_write_rules.* from "./persistence_write_contract"
//
// 1. Carry one more variable, `var s: Contract`, which starts as `fresh`.
// 2. Tell it what happens, with the functions under "What users do", "What Pekko shows" and "What the
//    journal answers". A step in which nothing of this happens keeps `s`.
//    A turn of the actor is one step: `handle`, `tell` or `recover` with all calls of the handler, and
//    `tell` for each deferred call whose handler ran within the turn. `beginWrite` is the moment when a
//    request leaves the actor. Its journal is called in a turn of its own, so from outside the call can
//    be seen later, even after the actor has stopped.
//    Pass the commands, senders, numbers and requests of your own system, never those that `s` expects.
//    Only the identity of a new event comes from here: it is `s.asked.length()`.
// 3. Check `contractHolds(s, quiet)`. `quiet` says that your system has no step left, whatever users,
//    the store and the clock have still to do. An open write is no reason for `quiet` to be false: then
//    `nothingWaitsForADriver` would never look at an actor that waits for its journal.
//
// What Pekko promises to the user of the actor:
//
// - `commandsInOrder`. Commands are handled in the order of their arrival, each once, also those that
//   were stashed in between: persistence.md:225-230, Eventsourced.scala:954-964 and 989-992,
//   PersistentActorSpec.scala:1509-1521. A restart keeps the commands that wait and does not repeat the
//   one that failed: Eventsourced.scala:280-300, EventSourcedActorFailureSpec.scala:265-276.
// - `holdObeyed`. No command begins between `persist`, `persistAll` or `defer` and the end of the last
//   handler, nested calls included: persistence.md:83-86 and 385-389, PersistentActor.scala:182-186 and
//   282-283, Eventsourced.scala:957 and 972-993, PersistentActorSpec.scala:1483-1491. None begins while
//   the actor recovers (persistence.md:127-129) and none after a failed write.
// - `handlersInCallOrder`. The handlers run in the order of the calls, whatever methods are mixed, each
//   once at most: persistence.md:295, 335-344 and 399-408, Eventsourced.scala:114 and 855-857,
//   PersistentActorSpec.scala:1333-1375 and 1384-1435. Handlers of calls made before a restart or a stop
//   never run: persistence.md:310-315 and 354-359, Eventsourced.scala:91 and 882-884,
//   EventSourcedActorFailureSpec.scala:290-303.
// - `deferredRunsAtOnce`. With nothing open, `defer` and `deferAsync` run their handler within the call:
//   PersistentActor.scala:269 and 291, Eventsourced.scala:498-499 and 514-515,
//   PersistentActorSpec.scala:1436-1447.
// - `senderIsKept`. A handler sees the sender of the command that made the call: persistence.md:76-77 and
//   335-336, PersistentActor.scala:188-190, journal/AsyncWriteJournal.scala:284, 293, 299 and 309.
// - `toldWhatTheJournalAnswered`. The handler of a stored event runs when the journal has said that it is
//   stored: persistence.md:74-76, Eventsourced.scala:881-892. A rejected event has `onPersistRejected`
//   instead, and the actor goes on: persistence.md:89-91 and 439-441, Eventsourced.scala:893-900,
//   EventSourcedActorFailureSpec.scala:232-242.
// - `failureIsTheEnd`. After a failed write `onPersistFailure` is called once, with the first event of the
//   write, and the actor stops: persistence.md:88-89 and 422-429, Eventsourced.scala:901-908,
//   EventSourcedActorFailureSpec.scala:212-231. Deferred calls ahead of that event still run their
//   handler, and nothing more is written, also not what `onPersistFailure` asks for (code only, on the
//   jar): journal/AsyncWriteJournal.scala:303-315, Eventsourced.scala:924-927.
// - `answersInOrder`. The actor hears the answers of its journal in the order of the requests, whichever
//   the store completes first: reference.conf:159-173, journal/AsyncWriteJournal.scala:251-252 and
//   579-600, journal/AsyncWriteJournalResponseOrderSpec.scala:65-81. One incarnation has one request open
//   at a time, so its user sees this only after a restart: the answers to the former incarnation come
//   first.
// - `keptUntilTheStop`. A command becomes a dead letter only when the actor has stopped, and then all that
//   wait do (code only): Eventsourced.scala:309-313. Their order is not promised. After a failed `persist`
//   the command that the failure released comes behind the others that were stashed (lines 905-907 and
//   989-992, on the jar).
//
// What Pekko promises to the journal:
//
// - `writesInCallOrder`. It is asked to write what the actor asked for, in that order, each event once,
//   and nothing that was deferred: journal/AsyncWriteJournal.scala:246-259. The sequence numbers have no
//   gap, and a rejected event has used its number up (code only): Eventsourced.scala:357-360 and 897,
//   PersistentActorJournalProtocolSpec.scala:219-229.
// - `unitsStayWhole`. The events of one `persistAll` are one atomic write in one request:
//   persistence.md:450-455, journal/AsyncWriteJournal.scala:454-459, Eventsourced.scala:423-442.
// - `oneWriteAtATime`. The next request comes after the last one is completed: persistence.md:464-468,
//   journal/AsyncWriteJournal.scala:494-495, Eventsourced.scala:362-367 and 920-922,
//   PersistentActorJournalProtocolSpec.scala:204-218.
// - `requestTakesAllThatWaits`. It has everything that was asked for until then: persistence.md:462-468,
//   persistence/src/main/resources/reference.conf:113-116, Eventsourced.scala:846-853,
//   PersistentActorJournalProtocolSpec.scala:219-254.
// - `noCallIsLost`. What a handler asked for before it threw is written too, unless something earlier is
//   still open (code only): Eventsourced.scala:946-958, EventSourcedActorFailureSpec.scala:253-276,
//   PersistentActorJournalProtocolSpec.scala:255-272.
//
// To both:
//
// - `nothingWaitsForADriver`. What can go on goes on by itself. While only `persistAsync` and
//   `deferAsync` are open, commands do not wait: persistence.md:291-295, PersistentActor.scala:225-228,
//   Eventsourced.scala:982-986, PersistentActorSpec.scala:1254-1268 and 1469-1482.
//
// Where the code of Pekko does not do what its document says. The contract follows the code:
//
// - `persist`, `persistAll` or `defer` in the handler of a `persistAsync` or `deferAsync` event, while
//   commands are not held. The document says that the calls keep their meaning (persistence.md:363-364 and
//   407-408), and PersistentActorSpec.scala:1619-1630 checks it with a command that comes late. But only
//   the end of a command's turn looks at the count of such calls (Eventsourced.scala:957), and only an
//   actor that holds commands counts them down (lines 961-964 and 979-993). So one more command can begin
//   before that handler. If the handler comes first, the actor handles one more command, holds the
//   others, and never goes on. On the jar.
// - The document says that a rejected event leaves the actor as it was, ready for the next command
//   (persistence.md:89-91). What `onPersistRejected` itself persists or defers is handed over only when the
//   next handler ends (Eventsourced.scala:893-900: no call of `flushBatch`), and it holds the commands in
//   the same late way. On the jar.
//
// - The internal stash keeps the order of the commands (persistence.md:225-230). When a hold ends, one
//   command leaves the stash (Eventsourced.scala:989-992), and a restart puts all others in front of it
//   (line 282). That happens when `onPersistRejected` throws, since the command leaves the stash before
//   that call (lines 898-899), and when the failure of another child restarts the actor just then
//   (AllForOneStrategy). On the jar. Afterwards nothing is said about the order (`loose`). The rules see
//   the first case. A model with the second one sets `loose` at such a restart.
//
// Where Pekko promises less than one might expect:
//
// - After a failed write nobody knows whether the events are stored: Eventsourced.scala:187-188,
//   persistence.md:425-426. A write that the circuit breaker gives up after `call-timeout` has failed for
//   the actor, although the store may still finish it: reference.conf:129-133,
//   actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:837-853.
// - A restart while an answer is still to come (`lateAnswers`, on the jar). The message that completes a
//   request has no instance id, so the new incarnation takes it for its own
//   (Eventsourced.scala:920-922). Then a second write can go out while the first is open, and the two
//   incarnations can use one sequence number. If the handler of `RecoveryCompleted` calls `persist` or
//   `defer` as well, the late answers come out of the stash and the next command is not taken out after
//   them (lines 834-843 and 882-891): commands can be stuck, or be overtaken by newer ones (`loose`).
// - A deferred call that is handed over together with a later `persist` waits for that write as well
//   (journal/AsyncWriteJournal.scala:271-301, on the jar). The contract lets it run earlier, too. If only
//   deferred calls wait, the journal is not called at all (lines 248-253).
// - Nothing is said about the order between a command that waits and the handler of a `persistAsync`
//   event, once both can run. The code takes the commands that were stashed first
//   (Eventsourced.scala:989-992, actor/src/main/scala/org/apache/pekko/actor/Stash.scala:209-212).
// - With `write-response-global-order = off` (reference.conf:159-173) the answers to one request are sent
//   one by one, and those of the next can come in between. A handler is then given the event of another
//   one (Eventsourced.scala:855-857, on the jar). The contract is about the default, `on`.
// - A PoisonPill overtakes the commands that are stashed: persistence.md:528-546. Here it is a stop.
// - A full internal stash throws, drops or replies (Eventsourced.scala:222-235). It has no limit by
//   default, and none here. The user's own `stash` changes the order on purpose, and `unstashAll` puts its
//   messages in front of those that wait for a `persist` (lines 590-595).
//
// The execution model, by its principles. Sequential processing: all handlers run in the turns of the
// actor. No shared mutable state: the journal is an actor of its own on `plugin-dispatcher`
// (reference.conf:107-108, Persistence.scala:402-425), its store completes futures on any thread, and
// every answer comes back as a message. Fire and forget: the actor hands a request over and goes on.
// Let it crash: a failed write stops the actor, because its state is in doubt.
//
// The typed EventSourcedBehavior uses the same protocol, and its user sees some things differently
// (persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/internal/Running.scala): the
// event handler runs before the write and only the side effects wait for it (lines 541-548 and 815-833),
// a rejection throws (849-857), a PoisonPill waits for the journal (883-886), and commands wait for a
// snapshot (900-916). Stashed commands are lost at a restart: typed/persistence.md:676-678.
//
// How it was checked. TLC has searched the whole system with two commands and three events (1,159,366
// states, depth 25). The published jar of 2.0.0 has played 4,000 walks of `settledStep` with up to six
// commands and ten events, compared after every step, and 3,600 histories of the jar under random users,
// stores and schedules keep `contractHolds`.
//
// Changed on purpose: nothing a user can observe. That an actor handles one message at a time, and that a
// send does not wait, is stated in crates/actor/bundle/specs/mailbox_contract.qnt, so a turn and a send
// are one step here. A recovery is one step too.

// The contract as pure functions. This is the module to import.
module persistence_write_rules {
  // One call in a handler. Two events stand for any higher number.
  type Call = { stored: bool, holds: bool, size: int }

  pure val persist: Call = { stored: true, holds: true, size: 1 }
  pure val persistAll: Call = { stored: true, holds: true, size: 2 }
  pure val persistAsync: Call = { stored: true, holds: false, size: 1 }
  pure val persistAllAsync: Call = { stored: true, holds: false, size: 2 }
  pure val defer: Call = { stored: false, holds: true, size: 1 }
  pure val deferAsync: Call = { stored: false, holds: false, size: 1 }

  // One event of a call.
  type Event = {
    // Its place among all events that the actor ever asked for, and that of the first event in its
    // atomic write.
    id: int,
    unit: int,
    // Its sequence number. A deferred event is not stored and has 0.
    number: int,
    // Commands wait for its handler.
    holds: bool,
    // Its handler runs within the call.
    atOnce: bool,
    // The command whose sender its handler sees.
    sender: int,
  }

  // The sender while the actor handles `RecoveryCompleted`.
  pure val Nobody = -1

  // An event that the journal is asked to write. `write` is the first event of that request.
  type Entry = { id: int, unit: int, number: int, write: int }

  // What the actor hears about an event. "handled": its handler runs. "rejected": `onPersistRejected`.
  // "failed": `onPersistFailure`.
  type Told = { id: int, how: str, sender: int }

  // What can be seen from outside, each list in that order. A command is its place in the order of arrival.
  type Observation = {
    handled: List[int],
    told: List[Told],
    entries: List[Entry],
    deadLetters: Set[int],
    stopped: bool,
  }

  type Contract = {
    observed: Observation,
    // What users have done: how many commands they sent, and the events that the actor asked for.
    sent: int,
    asked: List[Event],
    // What the journal has answered. Requests and atomic writes have the name of their first event.
    open: Set[int],
    failed: Set[int],
    rejected: Set[int],
    // What the rules remember. How long the lists were when this incarnation began.
    since: { asked: int, told: int, entries: int },
    // How many events were ready to be handed over at the end of the last turn, and when the last request
    // began. Only calls in `onPersistRejected` are not ready at the end of their turn.
    ready: int,
    taken: int,
    // The last sequence number in use.
    last: int,
    recovering: bool,
    // Commands wait, and how many events hold them as Pekko counts.
    held: bool,
    holders: int,
    // A command began although commands had to wait.
    early: bool,
    // An incarnation ended with events that could have been handed over.
    lost: bool,
    // The last turn was an `onPersistRejected` that ended the hold.
    released: bool,
    // Answers to a former incarnation may still come.
    lateAnswers: bool,
    // Nothing more is promised about the order of the commands, and whether they wait for a handler.
    loose: bool,
  }

  pure val fresh: Contract = {
    observed: { handled: List(), told: List(), entries: List(), deadLetters: Set(), stopped: false },
    sent: 0, asked: List(), open: Set(), failed: Set(), rejected: Set(),
    since: { asked: 0, told: 0, entries: 0 }, ready: 0, taken: 0, last: 0,
    recovering: true, held: true, holders: 0,
    early: false, lost: false, released: false, lateAnswers: false, loose: false,
  }

  pure def isStored(event: Event): bool = event.number > 0

  // The actor has asked for an event `id` of this kind.
  pure def isAsked(c: Contract, id: int, ofThisKind: Event => bool): bool =
    c.asked.indices().exists(i => i == id and ofThisKind(c.asked[i]))

  pure def isWritten(c: Contract, id: int): bool =
    c.observed.entries.indices().exists(i => c.observed.entries[i].id == id)

  // The event that the actor hears about next. It has not heard about any from there on.
  pure def nextOutcome(c: Contract): int = c.since.asked + c.observed.told.length() - c.since.told
  pure def unheard(c: Contract): Set[int] = c.asked.indices().filter(id => id >= nextOutcome(c))

  pure def heardOfAFailure(c: Contract): bool =
    c.observed.told.indices().exists(i => c.observed.told[i].how == "failed")

  pure def mustWait(c: Contract): bool =
    (c.held and not(c.loose)) or c.recovering or c.observed.stopped or heardOfAFailure(c)

  // All that is ready has left the actor, or waits behind something that is still open.
  pure def handedOver(c: Contract): bool = heardOfAFailure(c) or unheard(c).forall(id =>
    (id == nextOutcome(c) and id < c.ready and isStored(c.asked[id])) implies isWritten(c, id))

  pure def ask(c: Contract, call: Call, sender: int): Contract = {
    val id = c.asked.length()
    // Whatever is open are deferred calls of this turn, and their handlers have run by now.
    val atOnce = not(call.stored) and unheard(c).forall(other => c.asked[other].atOnce)
    val event = {
      id: id, unit: id, number: if (call.stored) c.last + 1 else 0,
      holds: call.holds, atOnce: atOnce, sender: sender,
    }
    val events =
      if (call.size == 1) List(event) else List(event, { ...event, id: id + 1, number: c.last + 2 })
    {
      ...c, asked: c.asked.concat(events), last: if (call.stored) c.last + call.size else c.last,
      holders: if (call.holds and not(atOnce)) c.holders + call.size else c.holders,
    }
  }
  pure def askAll(c: Contract, calls: List[Call], sender: int): Contract =
    calls.foldl(c, (x, call) => ask(x, call, sender))

  // What users do. The new command is `c.sent`.
  pure def send(c: Contract): Contract = { ...c, sent: c.sent + 1 }

  // What Pekko shows. The handler of a command runs and makes these calls. What the handler of a deferred
  // event calls, if it runs at once, counts as a call of the handler around it.
  pure def handle(c: Contract, command: int, calls: List[Call]): Contract = {
    val after = askAll({
      ...c, early: c.early or mustWait(c),
      observed: { ...c.observed, handled: c.observed.handled.append(command) },
    }, calls, command)
    { ...after, held: after.holders > 0, ready: after.asked.length(), released: false }
  }

  // The actor hears about an event, and the handler makes these calls.
  pure def tell(c: Contract, told: Told, calls: List[Call]): Contract = {
    val atOnce = isAsked(c, told.id, event => event.atOnce)
    // Only an actor that holds commands counts down.
    pure def settle(x: Contract): Contract = {
      val holders =
        if (x.held and not(atOnce) and isAsked(c, told.id, event => event.holds)) x.holders - 1
        else x.holders
      {
        ...x, holders: holders, held: x.held and holders > 0,
        released: if (atOnce) x.released else told.how == "rejected" and x.held and holders == 0,
        observed: { ...x.observed, told: x.observed.told.append(told) },
      }
    }
    if (told.how == "handled") {
      val after = settle(askAll(c, calls, told.sender))
      { ...after, ready: if (atOnce) c.ready else after.asked.length() }
    } else askAll(settle(c), calls, told.sender)
  }

  // A request leaves the actor.
  pure def beginWrite(c: Contract, request: List[Entry]): Contract = {
    ...c, open: c.open.union(Set(request.head().write)), taken: c.ready,
    observed: { ...c.observed, entries: c.observed.entries.concat(request) },
  }

  // An incarnation ends and forgets what it has not heard about.
  pure def forget(c: Contract): Contract = {
    ...c, lost: c.lost or not(handedOver(c)), holders: 0,
    since: {
      asked: c.asked.length(), told: c.observed.told.length(), entries: c.observed.entries.length(),
    },
  }

  pure def restart(c: Contract): Contract = {
    ...forget(c), recovering: true, held: true, released: false,
    lateAnswers: c.lateAnswers or unheard(c) != Set(),
    loose: c.loose or (c.released and c.observed.handled.length() + 1 < c.sent),
  }

  // The recovery has found `last` as the highest sequence number. The handler of `RecoveryCompleted`
  // makes these calls.
  pure def recover(c: Contract, last: int, calls: List[Call]): Contract = {
    val after = askAll({ ...c, recovering: false, last: last }, calls, Nobody)
    val held = after.holders > 0
    { ...after, held: held, ready: after.asked.length(), loose: c.loose or (held and c.lateAnswers) }
  }

  // The actor stops, whoever asked for it.
  pure def stop(c: Contract): Contract =
    { ...forget(c), observed: { ...c.observed, stopped: true } }

  pure def toDeadLetters(c: Contract, commands: Set[int]): Contract =
    { ...c, observed: { ...c.observed, deadLetters: c.observed.deadLetters.union(commands) } }

  // What the journal says. The request is completed, and these atomic writes of it are rejected.
  pure def answerWrite(c: Contract, write: int, units: Set[int]): Contract =
    { ...c, open: c.open.exclude(Set(write)), rejected: c.rejected.union(units) }

  // The request has failed, or the circuit breaker gives up.
  pure def failWrite(c: Contract, write: int): Contract =
    { ...c, open: c.open.exclude(Set(write)), failed: c.failed.union(Set(write)) }

  pure def saidOf(c: Contract, entry: Entry): str =
    if (entry.write.in(c.open)) "open"
    else if (entry.write.in(c.failed)) "failed"
    else if (entry.unit.in(c.rejected)) "rejected"
    else "handled"

  // The answer to a request comes when this one and all before it are completed.
  pure def isAnswered(c: Contract, write: int): bool = c.open.forall(other => other > write)

  // The promises to the user of the actor.
  pure def commandsInOrder(c: Contract): bool = c.observed.handled.indices().forall(i => and {
    c.observed.handled[i] < c.sent,
    if (c.loose)
      c.observed.handled.indices().forall(j => i != j implies c.observed.handled[i] != c.observed.handled[j])
    else c.observed.handled[i] == i,
  })

  pure def holdObeyed(c: Contract): bool = not(c.early)

  pure def handlersInCallOrder(c: Contract): bool = and {
    nextOutcome(c) <= c.asked.length(),
    c.observed.told.indices().forall(i => i >= c.since.told implies
      c.observed.told[i].id == c.since.asked + i - c.since.told),
  }

  pure def deferredRunsAtOnce(c: Contract): bool = unheard(c).forall(id => not(c.asked[id].atOnce))

  pure def senderIsKept(c: Contract): bool = c.observed.told.indices().forall(i => {
    val told = c.observed.told[i]
    isAsked(c, told.id, event => event.sender == told.sender)
  })

  pure def toldWhatTheJournalAnswered(c: Contract): bool = c.observed.told.indices().forall(i => {
    val told = c.observed.told[i]
    isAsked(c, told.id, event =>
      if (isStored(event)) c.observed.entries.indices().exists(j =>
        c.observed.entries[j].id == told.id and saidOf(c, c.observed.entries[j]) == told.how)
      else told.how == "handled")
  })

  pure def answersInOrder(c: Contract): bool = c.observed.told.indices().forall(i =>
    c.observed.entries.indices().forall(j => c.observed.entries[j].id == c.observed.told[i].id implies
      isAnswered(c, c.observed.entries[j].write)))

  // Only `defer` and `deferAsync` in `onPersistFailure` itself can still run their handler.
  pure def failureIsTheEnd(c: Contract): bool = and {
    c.observed.told.indices().forall(i => c.observed.told[i].how == "failed" implies
      c.observed.told.indices().forall(j =>
        j > i implies isAsked(c, c.observed.told[j].id, event => event.atOnce))),
    c.lateAnswers or c.failed.forall(write => write >= c.since.asked implies
      c.observed.entries.indices().forall(i => c.observed.entries[i].write <= write)),
  }

  pure def keptUntilTheStop(c: Contract): bool = c.observed.deadLetters.forall(command => and {
    c.observed.stopped, command < c.sent,
    c.observed.handled.indices().forall(i => c.observed.handled[i] != command),
  })

  // The promises to the journal.
  pure def writesInCallOrder(c: Contract): bool = c.observed.entries.indices().forall(i => {
    val entry = c.observed.entries[i]
    and {
      c.observed.entries.indices().forall(j => i < j implies entry.id < c.observed.entries[j].id),
      i >= c.since.entries implies (entry.id >= c.since.asked and entry.id < c.ready),
      isAsked(c, entry.id, event =>
        isStored(event) and event.number == entry.number and event.unit == entry.unit),
    }
  })

  pure def unitsStayWhole(c: Contract): bool = c.observed.entries.indices().forall(i => {
    val entry = c.observed.entries[i]
    c.asked.indices().forall(id => c.asked[id].unit == entry.unit implies
      c.observed.entries.indices().exists(j =>
        c.observed.entries[j].id == id and c.observed.entries[j].write == entry.write))
  })

  pure def oneWriteAtATime(c: Contract): bool = c.lateAnswers or {
    val ofThisIncarnation = c.open.filter(write => write >= c.since.asked)
    ofThisIncarnation.forall(a => ofThisIncarnation.forall(b => a == b))
  }

  pure def requestTakesAllThatWaits(c: Contract): bool = c.asked.indices().forall(id =>
    (id >= c.since.asked and id < c.taken and isStored(c.asked[id])) implies isWritten(c, id))

  pure def noCallIsLost(c: Contract): bool = not(c.lost)

  // The journal has the next word. A deferred call may be handed over with a later write, and waits for
  // it then.
  pure def waitsForTheJournal(c: Contract, id: int): bool = c.observed.entries.indices().exists(i => {
    val entry = c.observed.entries[i]
    not(isAnswered(c, entry.write)) and
      (if (isStored(c.asked[id])) entry.id == id else entry.write >= c.since.asked)
  })

  // The end of a recovery is promised in persistence_recovery_contract.qnt.
  pure def nothingWaitsForADriver(c: Contract, quiet: bool): bool = quiet implies (
    if (c.observed.stopped) c.observed.handled.length() + c.observed.deadLetters.size() == c.sent
    else c.recovering or and {
      not(heardOfAFailure(c)),
      mustWait(c) or c.loose or c.observed.handled.length() == c.sent,
      unheard(c).forall(id =>
        (id == nextOutcome(c) and id < c.ready) implies waitsForTheJournal(c, id)),
    })

  pure def contractHolds(c: Contract, quiet: bool): bool = and {
    commandsInOrder(c),
    holdObeyed(c),
    handlersInCallOrder(c),
    deferredRunsAtOnce(c),
    senderIsKept(c),
    toldWhatTheJournalAnswered(c),
    answersInOrder(c),
    failureIsTheEnd(c),
    keptUntilTheStop(c),
    writesInCallOrder(c),
    unitsStayWhole(c),
    oneWriteAtATime(c),
    requestTakesAllThatWaits(c),
    noCallIsLost(c),
    nothingWaitsForADriver(c, quiet),
  }
}

// The simplest system that keeps the contract: a persistent actor, users who send commands and stop it,
// and a journal that answers or fails.
module persistence_write_contract {
  import persistence_write_rules.*

  pure val Commands = Set(0, 1, 2)
  pure val MaxEvents = 5

  // What a handler calls.
  pure val Scripts: Set[List[Call]] = Set(
    List(), List(persist), List(persistAll), List(persistAsync), List(defer), List(deferAsync),
    List(persistAsync, persist), List(persistAsync, defer), List(persistAsync, deferAsync),
    List(persist, persistAsync),
  )

  // How a handler ends. It returns, or it throws and the supervisor decides about the actor. A resumed
  // actor goes on as if the handler had returned: Eventsourced.scala:855-857 and 885-891,
  // EventSourcedActorFailureSpec.scala:253-264 and 277-289.
  pure val Endings = Set("returned", "resumed", "restarted", "stopped")

  var s: Contract
  // What is still to come of the last ending, or "none". Only a broken version falls "asleep".
  var verdict: str

  val waiting: Set[int] = Commands.filter(n => and {
    n < s.sent, not(n.in(s.observed.deadLetters)),
    s.observed.handled.indices().forall(i => s.observed.handled[i] != n),
  })
  val mayBegin: Set[int] = waiting.filter(n => and {
    verdict == "none", not(mustWait(s)), s.loose or n == s.observed.handled.length(),
  })

  // What the actor can hear about an event.
  pure def outcomeOf(c: Contract, id: int): str = {
    val entries = c.observed.entries.select(entry => entry.id == id)
    if (not(isStored(c.asked[id]))) "handled"
    else if (entries.length() == 0 or not(isAnswered(c, entries.head().write))) "open"
    else saidOf(c, entries.head())
  }
  val due: Set[Told] = unheard(s).filter(id => and {
    verdict == "none", not(heardOfAFailure(s)), id == nextOutcome(s), id < s.ready,
    outcomeOf(s, id) != "open",
  }).map(id => { id: id, how: outcomeOf(s, id), sender: s.asked[id].sender })

  // The events that wait for the next request, and the requests of this incarnation without an answer.
  val unwritten: List[Event] = s.asked.select(event => and {
    isStored(event), event.id >= s.since.asked, event.id < s.ready, not(isWritten(s, event.id)),
  })
  val mine: Set[int] = s.observed.entries.indices().map(i => s.observed.entries[i].write)
    .filter(write => write >= s.since.asked and not(isAnswered(s, write)))
  val mayWrite = and {
    unwritten.length() > 0, mine == Set() or s.lateAnswers,
    s.failed.forall(write => write < s.since.asked),
  }

  val mustStop = verdict == "stopped" or (heardOfAFailure(s) and not(s.observed.stopped))
  val quiet = and {
    mayBegin == Set(), due == Set(), not(mayWrite), not(mustStop), verdict != "restarted",
  }

  // What the system does by itself. When a turn ends, the deferred calls have run that found nothing open.
  pure def runAtOnce(c: Contract): Contract = c.asked.foldl(c, (x, event) =>
    if (event.atOnce and event.id == nextOutcome(x))
      tell(x, { id: event.id, how: "handled", sender: event.sender }, List())
    else x)
  // After `onPersistFailure` the actor stops, whatever that does and however it ends.
  action turn(after: Contract, ending: str): bool = all {
    after.asked.length() <= MaxEvents, s' = after,
    verdict' = if (heardOfAFailure(after) or ending.in(Set("returned", "resumed"))) "none" else ending,
  }

  action commandBegins(scripts: Set[List[Call]], endings: Set[str]): bool = {
    nondet command = mayBegin.oneOf()
    nondet calls = scripts.oneOf()
    nondet ending = endings.oneOf()
    turn(runAtOnce(handle(s, command, calls)), ending)
  }

  action outcomeIsTold(scripts: Set[List[Call]], endings: Set[str]): bool = {
    nondet told = due.oneOf()
    nondet calls = scripts.oneOf()
    nondet ending = endings.oneOf()
    turn(runAtOnce(tell(s, told, calls)), ending)
  }

  action change(after: Contract): bool = all { s' = after, verdict' = verdict }
  action end(after: Contract): bool = all { s' = after, verdict' = "none" }

  pure def requestOf(events: List[Event]): List[Entry] = events.foldl(List(), (request, event) =>
    request.append({
      id: event.id, unit: event.unit, number: event.number, write: events.head().id,
    }))
  action writeBegins = all { mayWrite, change(beginWrite(s, requestOf(unwritten))) }

  action actorRestarts = all { verdict == "restarted", handedOver(s), end(restart(s)) }

  action actorStops = all { mustStop, handedOver(s), end(toDeadLetters(stop(s), waiting)) }

  // An event of an open or failed write can be stored or not, so a recovery may find its number.
  val found: Set[int] = {
    val entries = s.observed.entries
    val stored = entries.indices().filter(i => saidOf(s, entries[i]) == "handled")
    val doubtful = entries.indices().filter(i => saidOf(s, entries[i]).in(Set("open", "failed")))
    stored.union(doubtful).map(i => entries[i].number).union(Set(0))
      .filter(n => stored.forall(i => entries[i].number <= n))
  }
  action recoveryEnds(numbers: Set[int], scripts: Set[List[Call]]): bool = {
    nondet last = numbers.oneOf()
    nondet calls = scripts.oneOf()
    all { s.recovering, turn(runAtOnce(recover(s, last, calls)), "returned") }
  }

  // What the journal does.
  action writeSucceeds = {
    nondet write = s.open.oneOf()
    nondet units = s.asked.indices().filter(id =>
      s.observed.entries.indices().exists(i =>
        s.observed.entries[i].unit == id and s.observed.entries[i].write == write)).powerset().oneOf()
    change(answerWrite(s, write, units))
  }
  action writeFails = { nondet write = s.open.oneOf() change(failWrite(s, write)) }

  // What users do.
  action commandArrives = all {
    s.sent.in(Commands),
    change(if (s.observed.stopped) toDeadLetters(send(s), Set(s.sent)) else send(s)),
  }
  action userStopsActor =
    all { not(s.observed.stopped), handedOver(s), end(toDeadLetters(stop(s), waiting)) }

  action init = all { s' = fresh, verdict' = "none" }
  action step = any {
    commandBegins(Scripts, Endings), outcomeIsTold(Scripts, Endings), writeBegins,
    actorRestarts, actorStops, recoveryEnds(found, Scripts), writeSucceeds, writeFails,
    commandArrives, userStopsActor,
  }

  // The part of `step` with one possible outcome, for the replay. Users and the journal act only when the
  // system has no step of its own left, and commands that wait go first, as in the code (see the header).
  // Three things are left to `step`: calls that store something behind a deferred call, which can go with
  // this request or with the next one, what a late answer to a former incarnation can bring forward, and
  // the order of the commands after a restart out of `onPersistRejected`.
  pure def storing(calls: List[Call]): bool = calls.indices().exists(i => calls[i].stored)
  pure def holding(calls: List[Call]): bool = calls.indices().exists(i => calls[i].holds)
  val settledScripts =
    if (unheard(s).exists(id => not(isStored(s.asked[id]))) or (s.lateAnswers and mine != Set()))
      Scripts.filter(calls => not(storing(calls)))
    else Scripts
  val settledEndings =
    if (due.exists(told => told.how == "rejected") and waiting.size() > 1) Endings.exclude(Set("restarted"))
    else Endings
  action settledStep = any {
    writeBegins,
    all {
      not(mayWrite),
      any {
        commandBegins(settledScripts, Endings),
        all { mayBegin == Set(), outcomeIsTold(settledScripts, settledEndings) },
        actorRestarts,
        actorStops,
        recoveryEnds(found.filter(n => found.forall(m => n <= m)),
          Scripts.filter(calls => not(s.lateAnswers and holding(calls)))),
      },
    },
    all { quiet, not(s.recovering), any { commandArrives, userStopsActor, writeSucceeds, writeFails } },
  }

  val invariant = contractHolds(s, quiet)

  // Broken versions. None is part of `step`; each run below names what catches it.
  val isAwake = verdict == "none" and not(s.observed.stopped)
  val nextInLine = unheard(s).filter(id => id == nextOutcome(s))

  action beginBugIgnoresHold = all {
    isAwake, not(s.recovering), mustWait(s), waiting != Set(),
    end(handle(s, s.observed.handled.length(), List())),
  }
  action beginBugNewestFirst = all {
    isAwake, not(mustWait(s)), waiting.size() > 1, end(handle(s, s.sent - 1, List())),
  }
  action beginBugRepeatsTheLast = all {
    isAwake, not(mustWait(s)), s.observed.handled.length() > 0,
    end(handle(s, s.observed.handled[s.observed.handled.length() - 1], List())),
  }
  // Commands wait for `persistAsync` as they do for `persist`.
  action beginBugAsyncHolds = {
    nondet command = mayBegin.oneOf()
    all { s' = handle(s, command, List(persistAsync)), verdict' = "asleep" }
  }
  // A deferred call goes to the journal and back although nothing is open.
  action beginBugDefersAlways =
    { nondet command = mayBegin.oneOf() end(handle(s, command, List(deferAsync))) }

  action tellBugSecondFirst = {
    nondet id = unheard(s).filter(id => id == nextOutcome(s) + 1 and outcomeOf(s, id) != "open").oneOf()
    all { isAwake, end(tell(s, { id: id, how: outcomeOf(s, id), sender: s.asked[id].sender }, List())) }
  }
  action tellBugBeforeTheAnswer = {
    nondet id = nextInLine.filter(id => outcomeOf(s, id) == "open").oneOf()
    all { isAwake, end(tell(s, { id: id, how: "handled", sender: s.asked[id].sender }, List())) }
  }
  // The answer to a later request overtakes that to the former incarnation.
  action tellBugOvertakes = {
    nondet id = nextInLine.filter(id => s.observed.entries.indices().exists(i =>
      s.observed.entries[i].id == id and saidOf(s, s.observed.entries[i]) == "handled" and
        not(isAnswered(s, s.observed.entries[i].write)))).oneOf()
    all { isAwake, end(tell(s, { id: id, how: "handled", sender: s.asked[id].sender }, List())) }
  }
  action tellBugIgnoresTheRejection = {
    nondet told = due.filter(told => told.how == "rejected").oneOf()
    end(tell(s, { ...told, how: "handled" }, List()))
  }
  action tellBugHidesTheSender = {
    nondet told = due.filter(told => told.sender != Nobody).oneOf()
    end(tell(s, { ...told, sender: Nobody }, List()))
  }
  action tellBugOfTheFormerIncarnation = {
    nondet id = s.asked.indices().filter(id =>
      id < s.since.asked and s.observed.told.indices().forall(i => s.observed.told[i].id != id)).oneOf()
    all { isAwake, end(tell(s, { id: id, how: "handled", sender: s.asked[id].sender }, List())) }
  }
  // What the document says about `persist` in the handler of a `persistAsync` event, but not the code.
  action tellBugHoldsAtOnce = {
    nondet told = due.filter(told => told.how == "handled").oneOf()
    all { not(mustWait(s)), s' = tell(s, told, List(persist)), verdict' = "asleep" }
  }
  action tellBugEveryFailedEvent = {
    nondet id = nextInLine.filter(id => outcomeOf(s, id) == "failed").oneOf()
    all { heardOfAFailure(s), end(tell(s, { id: id, how: "failed", sender: s.asked[id].sender }, List())) }
  }
  action tellBugFailureWithoutStop = {
    nondet told = due.filter(told => told.how == "failed").oneOf()
    all { s' = tell(s, told, List()), verdict' = "asleep" }
  }

  action writeBugSecondWrite =
    all { unwritten.length() > 0, mine != Set(), change(beginWrite(s, requestOf(unwritten))) }
  action writeBugAfterAFailure = all {
    unwritten.length() > 0, s.failed.exists(write => write >= s.since.asked),
    change(beginWrite(s, requestOf(unwritten))),
  }
  action writeBugSplitsTheUnit = all {
    mayWrite, unwritten.length() > 1, unwritten[1].unit == unwritten[0].unit,
    change(beginWrite(s, requestOf(List(unwritten.head())))),
  }
  action writeBugTakesTheFirst = all {
    mayWrite, unwritten.length() > 1, unwritten[1].unit != unwritten[0].unit,
    change(beginWrite(s, requestOf(List(unwritten.head())))),
  }
  // The number of a rejected event is used again.
  action writeBugReusesTheNumber = all {
    mayWrite, s.rejected != Set(),
    change(beginWrite(s, requestOf(List({ ...unwritten.head(), number: unwritten.head().number - 1 })))),
  }
  action writeBugStoresTheDeferred = {
    nondet id = nextInLine.filter(id => not(isStored(s.asked[id]))).oneOf()
    all { isAwake, change(beginWrite(s, requestOf(List(s.asked[id])))) }
  }
  action writeBugOfTheFormerIncarnation = {
    nondet id = s.asked.indices().filter(id =>
      id < s.since.asked and isStored(s.asked[id]) and not(isWritten(s, id))).oneOf()
    all { isAwake, change(beginWrite(s, requestOf(List(s.asked[id])))) }
  }
  // What `onPersistRejected` persists goes out at once.
  action writeBugTooEarly = {
    nondet id = nextInLine.filter(id => id >= s.ready and isStored(s.asked[id])).oneOf()
    all { isAwake, change(beginWrite(s, requestOf(List(s.asked[id])))) }
  }

  // What the handler asked for before it threw is dropped.
  action restartBugDropsTheCalls =
    all { verdict == "restarted", not(handedOver(s)), end(restart(s)) }
  // A restart empties the stash.
  action restartBugDropsTheCommands =
    all { verdict == "restarted", handedOver(s), waiting != Set(), end(toDeadLetters(restart(s), waiting)) }
  action stopBugDropsTheCommands = all { mustStop, handedOver(s), waiting != Set(), end(stop(s)) }

  // Steps of the runs below, with the calls that the handler makes.
  action starts(calls: List[Call]): bool = recoveryEnds(Set(0), Set(calls))
  action handles(calls: List[Call]): bool = commandBegins(Set(calls), Set("returned"))
  action handlesAnd(calls: List[Call], ending: str): bool = commandBegins(Set(calls), Set(ending))
  action hears(calls: List[Call]): bool = outcomeIsTold(Set(calls), Set("returned"))
  action answers(write: int, units: Set[int]): bool =
    all { write.in(s.open), change(answerWrite(s, write, units)) }
  pure def handled(id: int, sender: int): Told = { id: id, how: "handled", sender: sender }

  run commandsWaitForPersistTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives).then(commandArrives)
      .then(handles(List(persistAll))).then(writeBegins)
      .expect(invariant and quiet and s.observed.handled == List(0))
      .then(answers(0, Set())).then(hears(List()))
      .expect(invariant and mayBegin == Set())
      .then(hears(List())).then(handles(List())).then(handles(List()))
      .expect(invariant and quiet and s.observed.handled == List(0, 1, 2))

  run nestedPersistExtendsTheHoldTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives)
      .then(handles(List(persist))).then(writeBegins).then(answers(0, Set())).then(hears(List(persist)))
      .expect(invariant and mayBegin == Set()).then(writeBegins)
      .expect(invariant and quiet and s.observed.handled == List(0))
      .then(answers(1, Set())).then(hears(List())).then(handles(List()))
      .expect(invariant and quiet and s.observed.told == List(handled(0, 0), handled(1, 0)))

  run commandsGoOnDuringPersistAsyncTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handles(List(persistAsync, deferAsync)))
      .then(commandArrives).then(handles(List(persist)))
      .expect(invariant and quiet and s.observed.handled == List(0, 1, 2) and s.observed.told == List())
      // The next request takes all that waits, without the deferred event.
      .then(answers(0, Set())).then(writeBegins)
      .expect(invariant and s.observed.entries.length() == 3 and s.open == Set(1))
      .then(hears(List())).then(answers(1, Set()))
      .then(hears(List())).then(hears(List())).then(hears(List()))
      .expect(invariant and quiet and
        s.observed.told == List(handled(0, 0), handled(1, 1), handled(2, 1), handled(3, 2)))

  run deferredRunsWithinTheTurnTest =
    init.then(starts(List(deferAsync))).then(commandArrives).then(handles(List(defer)))
      .expect(invariant and quiet and s.observed.told == List(handled(0, Nobody), handled(1, 0)))

  run rejectionIsNotTheEndTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives)
      .then(handles(List(persistAll))).then(writeBegins).then(answers(0, Set(0)))
      .then(hears(List())).then(hears(List()))
      .expect(invariant and s.observed.told.length() == 2 and s.observed.told[1].how == "rejected")
      .then(handles(List(persist))).then(writeBegins)
      .expect(invariant and s.observed.entries[2].number == 3)

  run failureStopsTheActorTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handles(List(deferAsync)))
      .then(commandArrives).then(handles(List(persistAll)))
      .then(answers(0, Set())).then(writeBegins).then(hears(List()))
      .then(writeFails)
      // The deferred call is ahead of the failed event, and what its handler asks for is not written.
      .then(hears(List(persistAsync))).then(hears(List()))
      .expect(invariant and heardOfAFailure(s) and not(mayWrite))
      .then(actorStops)
      .expect(invariant and quiet and s.observed.told.length() == 3 and s.observed.stopped)

  run callsInOnPersistFailureTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(writeFails).then(hears(List(deferAsync, persist)))
      .expect(invariant and s.observed.told.length() == 2 and not(mayWrite)).then(actorStops)
      .expect(invariant and quiet and s.observed.entries.length() == 1)

  run stoppedActorLeavesItsCommandsTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(commandArrives).then(userStopsActor).then(commandArrives).then(answers(0, Set()))
      .expect(invariant and quiet and s.observed.deadLetters == Set(1, 2) and s.observed.told == List())

  run callsBeforeAnExceptionAreWrittenTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives)
      .then(handlesAnd(List(persistAsync), "restarted"))
      .expect(not(handedOver(s))).then(writeBegins).then(actorRestarts)
      .expect(invariant and s.lateAnswers and s.observed.entries.length() == 1)
      .then(starts(List())).then(answers(0, Set())).then(handles(List()))
      .expect(invariant and quiet and s.observed.handled == List(0, 1) and s.observed.told == List())

  // What the published jar did, where it does not follow its document.
  run commandSlipsInBeforeANestedPersistTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(answers(0, Set())).then(hears(List(persist))).then(writeBegins)
      .then(commandArrives).then(handles(List())).then(commandArrives)
      .expect(invariant and quiet and s.observed.handled == List(0, 1))
      .then(answers(1, Set())).then(hears(List())).then(handles(List()))
      .expect(invariant and quiet and s.observed.handled == List(0, 1, 2))

  run nestedPersistCanHoldForEverTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(answers(0, Set())).then(hears(List(persist))).then(writeBegins)
      .then(answers(1, Set())).then(hears(List()))
      .then(commandArrives).then(handles(List())).then(commandArrives)
      .expect(invariant and quiet and unheard(s) == Set() and s.observed.handled == List(0, 1))

  run callsInOnPersistRejectedWaitTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(answers(0, Set(0))).then(hears(List(persist)))
      .expect(invariant and quiet and not(isWritten(s, 1)))
      .then(commandArrives).then(handles(List())).then(writeBegins).then(commandArrives)
      .expect(invariant and quiet and isWritten(s, 1) and s.observed.handled == List(0, 1))

  run restartAfterARejectionChangesTheOrderTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(commandArrives).then(commandArrives).then(answers(0, Set(0)))
      .then(outcomeIsTold(Set(List()), Set("restarted"))).then(actorRestarts).then(starts(List()))
      .then(change(handle(s, 2, List()))).then(change(handle(s, 1, List())))
      .expect(invariant and quiet and s.observed.handled == List(0, 2, 1))

  run lateAnswerLetsASecondWriteGoTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(writeBegins).then(actorRestarts).then(starts(List()))
      .then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handles(List(persistAsync))).then(answers(0, Set())).then(writeBegins)
      .expect(invariant and s.open == Set(1, 2) and
        s.observed.entries[0].number == s.observed.entries[1].number)

  run answerWaitsForTheFormerIncarnationTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(writeBegins).then(actorRestarts).then(starts(List(persist))).then(writeBegins)
      .then(answers(1, Set()))
      .expect(invariant and quiet and s.open == Set(0) and s.observed.told == List())
      .then(answers(0, Set())).then(hears(List()))
      .expect(invariant and quiet and s.observed.told == List(handled(1, Nobody)))

  run lateAnswerLetsCommandsOvertakeTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(writeBegins).then(actorRestarts).then(answers(0, Set())).then(commandArrives)
      .then(starts(List(persist))).then(writeBegins).then(answers(1, Set())).then(hears(List()))
      .expect(contractHolds(s, true) and s.observed.handled == List(0))
      .then(commandArrives).then(change(handle(s, 2, List()))).then(change(handle(s, 1, List())))
      .expect(invariant and s.observed.handled == List(0, 2, 1))

  run beginBugIgnoresHoldTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives).then(handles(List(persist)))
      .then(beginBugIgnoresHold)
      .expect(commandsInOrder(s) and not(holdObeyed(s)))

  run beginBugIgnoresTheFailureTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(writeFails).then(hears(List())).then(commandArrives).then(beginBugIgnoresHold)
      .expect(commandsInOrder(s) and not(holdObeyed(s)))

  run beginBugNewestFirstTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives).then(beginBugNewestFirst)
      .expect(holdObeyed(s) and not(commandsInOrder(s)))

  run beginBugRepeatsTheLastTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(), "restarted"))
      .then(actorRestarts).then(starts(List())).then(beginBugRepeatsTheLast)
      .expect(holdObeyed(s) and not(commandsInOrder(s)))

  run beginBugAsyncHoldsTest =
    init.then(starts(List())).then(commandArrives).then(beginBugAsyncHolds).then(writeBegins)
      .expect(invariant).then(commandArrives)
      .expect(not(nothingWaitsForADriver(s, quiet)))

  run beginBugDefersAlwaysTest =
    init.then(starts(List())).then(commandArrives).then(beginBugDefersAlways)
      .expect(handlersInCallOrder(s) and not(deferredRunsAtOnce(s)))

  run tellBugSecondFirstTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAll))).then(writeBegins)
      .then(answers(0, Set())).then(tellBugSecondFirst)
      .expect(toldWhatTheJournalAnswered(s) and not(handlersInCallOrder(s)))

  run tellBugBeforeTheAnswerTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(tellBugBeforeTheAnswer)
      .expect(handlersInCallOrder(s) and not(toldWhatTheJournalAnswered(s)))

  run tellBugOvertakesTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(writeBegins).then(actorRestarts).then(starts(List(persist))).then(writeBegins)
      .then(answers(1, Set())).then(tellBugOvertakes)
      .expect(toldWhatTheJournalAnswered(s) and not(answersInOrder(s)))

  run tellBugIgnoresTheRejectionTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(answers(0, Set(0))).then(tellBugIgnoresTheRejection)
      .expect(handlersInCallOrder(s) and not(toldWhatTheJournalAnswered(s)))

  run tellBugHidesTheSenderTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(answers(0, Set())).then(tellBugHidesTheSender)
      .expect(toldWhatTheJournalAnswered(s) and not(senderIsKept(s)))

  run tellBugOfTheFormerIncarnationTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(writeBegins).then(actorRestarts).then(starts(List())).then(answers(0, Set()))
      .expect(invariant).then(tellBugOfTheFormerIncarnation)
      .expect(toldWhatTheJournalAnswered(s) and not(handlersInCallOrder(s)))

  run tellBugHoldsAtOnceTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(answers(0, Set())).then(tellBugHoldsAtOnce).then(writeBegins)
      .expect(invariant).then(commandArrives)
      .expect(not(nothingWaitsForADriver(s, quiet)))

  run tellBugEveryFailedEventTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAll))).then(writeBegins)
      .then(writeFails).then(hears(List())).expect(invariant).then(tellBugEveryFailedEvent)
      .expect(toldWhatTheJournalAnswered(s) and not(failureIsTheEnd(s)))

  run tellBugFailureWithoutStopTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(writeFails).then(tellBugFailureWithoutStop)
      .expect(failureIsTheEnd(s) and not(nothingWaitsForADriver(s, true)))

  run writeBugSecondWriteTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handles(List(persistAsync))).then(writeBugSecondWrite)
      .expect(writesInCallOrder(s) and not(oneWriteAtATime(s)))

  run writeBugAfterAFailureTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handles(List(persistAsync))).then(writeFails)
      .then(writeBugAfterAFailure)
      .expect(oneWriteAtATime(s) and not(failureIsTheEnd(s)))

  run writeBugSplitsTheUnitTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAll)))
      .then(writeBugSplitsTheUnit)
      .expect(writesInCallOrder(s) and not(unitsStayWhole(s)))

  run writeBugTakesTheFirstTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync, persist)))
      .then(writeBugTakesTheFirst)
      .expect(unitsStayWhole(s) and not(requestTakesAllThatWaits(s)))

  run writeBugReusesTheNumberTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(answers(0, Set(0))).then(hears(List())).then(commandArrives).then(handles(List(persist)))
      .then(writeBugReusesTheNumber)
      .expect(requestTakesAllThatWaits(s) and not(writesInCallOrder(s)))

  run writeBugStoresTheDeferredTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync, deferAsync)))
      .then(writeBegins).then(answers(0, Set())).then(hears(List())).then(writeBugStoresTheDeferred)
      .expect(oneWriteAtATime(s) and not(writesInCallOrder(s)))

  run writeBugOfTheFormerIncarnationTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persistAsync))).then(writeBegins)
      .then(commandArrives).then(handlesAnd(List(persistAsync), "restarted")).then(actorRestarts)
      .then(starts(List())).expect(invariant).then(writeBugOfTheFormerIncarnation)
      .expect(noCallIsLost(s) and not(writesInCallOrder(s)))

  run writeBugTooEarlyTest =
    init.then(starts(List())).then(commandArrives).then(handles(List(persist))).then(writeBegins)
      .then(answers(0, Set(0))).then(hears(List(persist))).then(writeBugTooEarly)
      .expect(oneWriteAtATime(s) and not(writesInCallOrder(s)))

  run restartBugDropsTheCallsTest =
    init.then(starts(List())).then(commandArrives).then(handlesAnd(List(persistAsync), "restarted"))
      .then(restartBugDropsTheCalls)
      .expect(requestTakesAllThatWaits(s) and not(noCallIsLost(s)))

  run restartBugDropsTheCommandsTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives)
      .then(handlesAnd(List(), "restarted")).then(restartBugDropsTheCommands)
      .expect(commandsInOrder(s) and not(keptUntilTheStop(s)))

  run stopBugDropsTheCommandsTest =
    init.then(starts(List())).then(commandArrives).then(commandArrives)
      .then(handlesAnd(List(), "stopped")).then(stopBugDropsTheCommands)
      .expect(keptUntilTheStop(s) and not(nothingWaitsForADriver(s, quiet)))
}
