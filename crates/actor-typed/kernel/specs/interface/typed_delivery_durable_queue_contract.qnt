// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A producer controller with a durable queue: it loads the unconfirmed messages before it starts, stores
// every message before it sends it, and stores every confirmation (#434).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:144-344, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:405-461, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-643, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:686-733, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:773-854
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:55-324
// Differences: late confirmations after a consumer replacement.
// CAUTION (2026-12-23, #2394): A confirmation from a replaced consumer must not discard messages
// held for its successor. This applies to the durable copy as well as the resend buffer.
//
// A step ends when the controller waits for its environment. The queue answers a command only in a step of its
// own, so a walk can put a failure between a command and its answer. A confirmation needs no answer, and the
// queue takes it at once. The queue is the one of the Pekko tests, which forgets an incomplete message when it
// starts and stores no message out of order (TestDurableProducerQueue.scala:34-104). A command that timed out is
// lost, so the queue does not handle it later.
// The timer that sends the first message again and `Resend` are in `typed_delivery_retry_contract.qnt`.
//
// The contract is `init` and `walk`, which the replays play. `quint verify` takes `init` and `step`, in two
// steps: `enterCheckpoint` puts the model into a state that a walk reaches (`...CheckpointTest`), and then every
// action from there has to keep `invariant`.
module typed_delivery_durable_queue_contract {
  import durable_producer_queue_rules.* from "./durable_producer_queue_contract"

  // fraktor-added: the last sequence of a walk.
  pure val LAST: int = 9

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:301
  // `durable-queue.retry-attempts` of the model.
  pure val ATTEMPTS: int = 3

  // fraktor-added: nothing happened yet in this step.
  pure val NOTHING_SEEN: Seen = { commands: [], sent: [], demand: NoDemand, replies: [] }

  // fraktor-added: checkpoint of `quint verify`, the queue is about to give back two messages.
  pure val READY_TO_LOAD: State = {
    queue: {
      currentSeqNr: 5, highestConfirmedSeqNr: 2,
      confirmedSeqNr: Map(NoQualifier -> { seqNr: 2, timestampMillis: 0 }),
      unconfirmed: [
        { seqNr: 3, content: 3, ack: false, qualifier: NoQualifier, timestampMillis: 0,
          isFirstChunk: true, isLastChunk: true },
        { seqNr: 4, content: 4, ack: false, qualifier: NoQualifier, timestampMillis: 0,
          isFirstChunk: true, isLastChunk: true },
      ],
    },
    pending: true, hasProducer: true, hasConsumer: true, phase: Loading(1), seen: NOTHING_SEEN,
  }

  // fraktor-added: checkpoint of `quint verify`, two messages are stored and not confirmed.
  pure val TWO_IN_FLIGHT: State = {
    queue: {
      currentSeqNr: 3, highestConfirmedSeqNr: 0, confirmedSeqNr: Map(),
      unconfirmed: [
        { seqNr: 1, content: 1, ack: false, qualifier: NoQualifier, timestampMillis: 0,
          isFirstChunk: true, isLastChunk: true },
        { seqNr: 2, content: 2, ack: true, qualifier: NoQualifier, timestampMillis: 0,
          isFirstChunk: true, isLastChunk: true },
      ],
    },
    pending: false, hasProducer: true, hasConsumer: true, seen: NOTHING_SEEN,
    phase: Active({
      requested: true, currentSeqNr: 3, confirmedSeqNr: 0, requestedSeqNr: 4, firstSeqNr: 1, registration: Original,
      replyAfterStore: Set(), supportResend: true, remainingChunks: [], storing: NotStoring,
      unconfirmed: [
        { seqNr: 1, isFirst: true, begins: true, ends: true, ack: false },
        { seqNr: 2, isFirst: false, begins: true, ends: true, ack: true },
      ],
    }),
  }

  // fraktor-added: checkpoint of `quint verify`, the first of three chunks is stored and the second one is not.
  pure val STORING_A_CHUNK: State = {
    queue: {
      currentSeqNr: 2, highestConfirmedSeqNr: 0, confirmedSeqNr: Map(),
      unconfirmed: [
        { seqNr: 1, content: 1, ack: false, qualifier: NoQualifier, timestampMillis: 0,
          isFirstChunk: true, isLastChunk: false },
      ],
    },
    pending: true, hasProducer: true, hasConsumer: true, seen: NOTHING_SEEN,
    phase: Active({
      requested: true, currentSeqNr: 2, confirmedSeqNr: 0, requestedSeqNr: 4, firstSeqNr: 1, registration: Original,
      replyAfterStore: Set(3), supportResend: true,
      unconfirmed: [{ seqNr: 1, isFirst: true, begins: true, ends: false, ack: false }],
      remainingChunks: [
        { seqNr: 2, isFirst: false, begins: false, ends: false, ack: false },
        { seqNr: 3, isFirst: false, begins: false, ends: true, ack: true },
      ],
      storing: InProgress({ seqNr: 2, attempt: 1, hadDemand: true }),
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:246-248
  // A message or a chunk. `isFirst` marks the first one for a consumer controller, `begins` and `ends` are the
  // marks of a chunk.
  type Piece = { seqNr: int, isFirst: bool, begins: bool, ends: bool, ack: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:120-128
  type Command = LoadState | StoreMessageSent(Piece) | StoreMessageConfirmed(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:139
  type Storing = NotStoring | InProgress({ seqNr: int, attempt: int, hadDemand: bool })

  // fraktor-added: one replacement per controller. Holding ends when the replacement confirms its first message.
  type Registration = Original | Holding | Replacement

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:130-142
  type Controller = {
    requested: bool, currentSeqNr: int, confirmedSeqNr: int, requestedSeqNr: int, firstSeqNr: int,
    registration: Registration, replyAfterStore: Set[int], supportResend: bool,
    unconfirmed: List[Piece], remainingChunks: List[Piece], storing: Storing,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:264-317
  // `Loading` has the number of the running attempt. `Loaded` waits for the producer or the consumer controller.
  type Phase = Loading(int) | Loaded | Active(Controller) | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:332-333
  type Demand = NoDemand | RequestNext({ currentSeqNr: int, confirmedSeqNr: int })

  // fraktor-added: what the environment of the controller sees in one step.
  type Seen = { commands: List[Command], sent: List[Piece], demand: Demand, replies: List[int] }

  // fraktor-added: `pending` is true while the queue has a command to answer.
  type State = {
    queue: Queue, pending: bool, hasProducer: bool, hasConsumer: bool, phase: Phase, seen: Seen,
  }

  // fraktor-added: what the queue has when a walk starts.
  type Content = EmptyQueue | TwoUnconfirmed | PartialMessage | NothingUnconfirmed

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: a stored message of the model. The timestamp is fixed, as in TestDurableProducerQueue.scala:53-54.
  pure def stored(piece: Piece): MessageSent = {
    seqNr: piece.seqNr, content: piece.seqNr, ack: piece.ack, qualifier: NoQualifier, timestampMillis: 0,
    isFirstChunk: piece.begins, isLastChunk: piece.ends,
  }

  // fraktor-added: a stored message in one piece without an acknowledgement.
  pure def whole(seqNr: int): MessageSent =
    stored({ seqNr: seqNr, isFirst: false, begins: true, ends: true, ack: false })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:61-67
  // The other two are from DurableProducerControllerSpec.scala:237-261 and DurableProducerControllerSpec.scala:302-306.
  pure def queueWith(content: Content): Queue = {
    val confirmations = confirmed(EMPTY, 2, NoQualifier, 0)
    match content {
      | EmptyQueue => EMPTY
      | TwoUnconfirmed =>
        { ...confirmations, currentSeqNr: 5, unconfirmed: [whole(3), whole(4)] }
      | PartialMessage => {
        ...confirmations, currentSeqNr: 6,
        unconfirmed: [
          whole(3),
          stored({ seqNr: 4, isFirst: false, begins: true, ends: false, ack: false }),
          stored({ seqNr: 5, isFirst: false, begins: false, ends: false, ack: false }),
        ],
      }
      | NothingUnconfirmed => { ...confirmed(EMPTY, 4, NoQualifier, 0), currentSeqNr: 5 }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:152-160
  // The queue drops an incomplete message when it starts, before it answers `LoadState`
  // (TestDurableProducerQueue.scala:41).
  pure def started(queue: Queue): State = {
    queue: cleanupPartialChunkedMessages(queue), pending: true, hasProducer: false, hasConsumer: false,
    phase: Loading(1), seen: { ...NOTHING_SEEN, commands: [LoadState] },
  }

  // fraktor-added: forgets what the last step showed.
  pure def quiet(s: State): State = { ...s, seen: NOTHING_SEEN }

  // fraktor-added: installs the controller.
  pure def active(s: State, c: Controller): State = { ...s, phase: Active(c) }

  // fraktor-added: the controller has sent `piece`.
  pure def send(s: State, piece: Piece): State =
    { ...s, seen: { ...s.seen, sent: s.seen.sent.append(piece) } }

  // fraktor-added: the controller has sent all of `pieces`.
  pure def sendAll(s: State, pieces: List[Piece]): State =
    { ...s, seen: { ...s.seen, sent: s.seen.sent.concat(pieces) } }

  // fraktor-added: the controller has asked the producer for a message.
  pure def ask(s: State, current: int, confirmation: int): State = {
    ...s,
    seen: { ...s.seen, demand: RequestNext({ currentSeqNr: current, confirmedSeqNr: confirmation }) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:847-854
  pure def storeMessageSent(s: State, c: Controller, piece: Piece, attempt: int): State = {
    ...s,
    pending: true,
    phase: Active({ ...c, storing: InProgress({ seqNr: piece.seqNr, attempt: attempt, hadDemand: c.requested }) }),
    seen: { ...s.seen, commands: s.seen.commands.append(StoreMessageSent(piece)) },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:714-733
  pure def sendChunk(s: State, c: Controller): State =
    if (c.remainingChunks.length() > 0 and c.storing == NotStoring
        and c.remainingChunks[0].seqNr <= c.requestedSeqNr)
      storeMessageSent(s, c, c.remainingChunks[0], 1)
    else active(s, c)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:240-262
  pure def createState(queue: Queue): Controller = {
    requested: false,
    currentSeqNr: queue.currentSeqNr,
    confirmedSeqNr: queue.highestConfirmedSeqNr,
    requestedSeqNr: queue.currentSeqNr,
    firstSeqNr: queue.highestConfirmedSeqNr + 1,
    registration: Original,
    replyAfterStore: Set(),
    supportResend: true,
    unconfirmed: queue.unconfirmed.foldl([], (pieces, sent) => pieces.append({
      seqNr: sent.seqNr, isFirst: pieces.length() == 0, begins: sent.isFirstChunk, ends: sent.isLastChunk,
      ack: sent.ack,
    })),
    remainingChunks: [],
    storing: NotStoring,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:319-344
  // The start sends the first unconfirmed message at once (ProducerControllerImpl.scala:674-678).
  pure def becomeActive(s: State): State = {
    val c = createState(s.queue)
    if (c.unconfirmed.length() == 0)
      ask(active(s, { ...c, requested: true }), c.currentSeqNr, c.confirmedSeqNr)
    else if (c.unconfirmed[0].seqNr == c.firstSeqNr)
      send(active(s, c), { ...c.unconfirmed[0], isFirst: true })
    else active(s, c)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:275-299
  pure def activateIfReady(s: State): State =
    if (s.hasProducer and s.hasConsumer and s.phase == Loaded) becomeActive(s) else s

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:407-455
  // Storage and the reply precede the demand check, even if a request arrived during storage.
  pure def onMsg(s: State, c: Controller): State =
    if (not(c.requested) or c.currentSeqNr > c.requestedSeqNr) { ...s, phase: Failed }
    else sendStored(s, c)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:407-447
  pure def sendStored(s: State, c: Controller): State = {
    val storedPiece = c.remainingChunks[0]
    val piece = { ...storedPiece, isFirst: storedPiece.begins and storedPiece.seqNr == c.firstSeqNr }
    val rest = c.remainingChunks.tail()
    val stepped = {
      ...c,
      requested: c.currentSeqNr != c.requestedSeqNr or rest.length() > 0,
      currentSeqNr: c.currentSeqNr + 1,
      unconfirmed: if (c.supportResend) c.unconfirmed.append(piece) else [],
      remainingChunks: rest,
      storing: NotStoring,
    }
    val sent = send(active(s, stepped), piece)
    if (c.currentSeqNr == c.requestedSeqNr) sent
    else if (piece.ends) ask(sent, stepped.currentSeqNr, stepped.confirmedSeqNr)
    else sendChunk(sent, stepped)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:562-586
  pure def storeCompleted(s: State, c: Controller): State = {
    val seqNr = c.currentSeqNr
    val replied =
      if (c.replyAfterStore.contains(seqNr))
        { ...s, seen: { ...s.seen, replies: s.seen.replies.append(seqNr) } }
      else s
    onMsg(replied, { ...c, replyAfterStore: c.replyAfterStore.exclude(Set(seqNr)) })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:602-638
  // A chunk that is not the first one goes back to the first chunk of its message.
  pure def storeAgain(s: State, c: Controller, attempt: int): State = {
    val piece = c.remainingChunks[0]
    if (piece.begins) storeMessageSent(s, c, piece, attempt)
    else {
      val firsts = c.unconfirmed.indices().filter(i => c.unconfirmed[i].begins)
      if (firsts == Set()) { ...s, phase: Failed, pending: false }
      else {
        val from = firsts.fold(-1, (a, b) => if (a > b) a else b)
        val chunks = c.unconfirmed.slice(from, c.unconfirmed.length()).concat(c.remainingChunks)
        storeMessageSent(s, {
          ...c,
          currentSeqNr: chunks[0].seqNr,
          unconfirmed: c.unconfirmed.slice(0, from),
          remainingChunks: chunks,
        }, chunks[0], attempt)
      }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:535-560
  // The reply after a confirmation is for a controller without a queue, so there is none here.
  pure def onAck(s: State, c: Controller, seqNr: int): { state: State, controller: Controller } = {
    val isNew = seqNr > c.confirmedSeqNr
    val command = StoreMessageConfirmed(seqNr)
    {
      state:
        if (isNew) {
          ...s,
          queue: confirmed(s.queue, seqNr, NoQualifier, 0),
          seen: { ...s.seen, commands: s.seen.commands.append(command) },
        } else s,
      controller: {
        ...c,
        confirmedSeqNr: if (isNew) seqNr else c.confirmedSeqNr,
        registration: if (c.registration == Holding and seqNr >= c.firstSeqNr) Replacement else c.registration,
        unconfirmed: if (c.supportResend) c.unconfirmed.select(p => p.seqNr > seqNr) else [],
      },
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-523
  pure def receiveRequest(
    s: State, c: Controller, seqNr: int, upTo: int, supportResend: bool, viaTimeout: bool
  ): State = {
    val acked = onAck(s, c, seqNr)
    val unconfirmed = if (supportResend) acked.controller.unconfirmed else []
    val resent =
      if ((viaTimeout or seqNr == c.firstSeqNr or c.registration != acked.controller.registration) and supportResend)
        sendAll(acked.state, unconfirmed)
      else acked.state
    val limit =
      if (not(supportResend) and upTo <= c.currentSeqNr) c.currentSeqNr + (upTo - seqNr) else upTo
    val registration = if (not(supportResend) and c.registration == Holding) Replacement else acked.controller.registration
    val stepped = { ...acked.controller, registration: registration, supportResend: supportResend, unconfirmed: unconfirmed }
    if (limit <= c.requestedSeqNr) active(resent, stepped)
    else {
      val raised = { ...stepped, requestedSeqNr: limit }
      if (c.storing != NotStoring) active(resent, raised)
      else if (c.remainingChunks.length() > 0) sendChunk(resent, raised)
      else if (not(c.requested) and limit > c.currentSeqNr)
        ask(active(resent, { ...raised, requested: true }), c.currentSeqNr, seqNr)
      else active(resent, raised)
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:525-533
  pure def receiveAck(s: State, c: Controller, seqNr: int): State = {
    val acked = onAck(s, c, seqNr)
    val resent =
      if (seqNr == c.firstSeqNr or c.registration != acked.controller.registration)
        sendAll(acked.state, acked.controller.unconfirmed)
      else acked.state
    active(resent, acked.controller)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:735-771
  pure def chunksOf(c: Controller, count: int, ack: bool): List[Piece] =
    [0, 1, 2].slice(0, count).foldl([], (pieces, i) => pieces.append({
      seqNr: c.currentSeqNr + i, isFirst: c.currentSeqNr + i == c.firstSeqNr,
      begins: i == 0, ends: i == count - 1, ack: ack and i == count - 1,
    }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:774-807
  pure def receiveMessage(s: State, c: Controller, count: int, ack: bool): State = {
    val chunks = chunksOf(c, count, ack)
    val replies = if (ack) Set(c.currentSeqNr + count - 1) else Set()
    storeMessageSent(s, {
      ...c, replyAfterStore: c.replyAfterStore.union(replies), remainingChunks: chunks,
    }, chunks[0], 1)
  }

  // fraktor-added: whether the controller is active.
  pure def isActive(phase: Phase): bool = match phase { | Active(_) => true | _ => false }

  // fraktor-added: whether the controller still keeps what is not confirmed.
  pure def canResend(phase: Phase): bool = match phase { | Active(c) => c.supportResend | _ => false }

  // fraktor-added: what `change` makes of an active controller.
  pure def whenActive(s: State, change: (State, Controller) => State): State =
    match s.phase { | Active(c) => change(s, c) | _ => s }

  // fraktor-added: what a consumer controller can have confirmed, or 0 for a new one.
  pure def confirmable(s: State, c: Controller): Set[int] =
    s.queue.unconfirmed.foldl(Set(0, c.confirmedSeqNr), (all_, sent) =>
      if (sent.isLastChunk and sent.seqNr < c.currentSeqNr) all_.union(Set(sent.seqNr)) else all_)

  // fraktor-added: whether a confirmation of `seqNr` can arrive.
  pure def canConfirm(s: State, seqNr: int): bool =
    match s.phase { | Active(c) => confirmable(s, c).contains(seqNr) | _ => false }

  // fraktor-added: whether the producer may send a message of `count` chunks.
  pure def accepts(phase: Phase, count: int): bool =
    match phase {
      | Active(c) => and {
        c.requested, c.remainingChunks.length() == 0, c.storing == NotStoring,
        c.currentSeqNr + count - 1 <= LAST,
      }
      | _ => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:75-93
  // Whether the queue answers the command that it has.
  pure def answers(s: State): bool = and {
    s.pending,
    match s.phase {
      | Loading(_) => true
      | Active(c) => match c.storing {
        | NotStoring => false
        | InProgress(entry) =>
          entry.seqNr == s.queue.currentSeqNr or entry.seqNr == s.queue.currentSeqNr - 1
      }
      | _ => false
    },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:75-89
  // A message that the queue has already is not stored a second time.
  pure def queueAfter(s: State): Queue =
    match s.phase {
      | Active(c) =>
        if (c.currentSeqNr == s.queue.currentSeqNr)
          addMessageSent(s.queue, stored(c.remainingChunks[0]))
        else s.queue
      | _ => s.queue
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:293-299
  pure def answered(s: State): State = {
    val done = { ...s, queue: queueAfter(s), pending: false }
    match s.phase {
      | Loading(_) => activateIfReady({ ...done, phase: Loaded })
      | Active(c) => storeCompleted(done, c)
      | _ => s
    }
  }

  // fraktor-added: whether the controller waits for an answer of the queue.
  pure def isWaiting(phase: Phase): bool =
    match phase {
      | Loading(_) => true
      | Active(c) => c.storing != NotStoring
      | _ => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:300-313
  // ProducerControllerImpl.scala:588-600 is the same for a message.
  pure def timedOut(s: State): State =
    match s.phase {
      | Loading(attempt) =>
        if (attempt >= ATTEMPTS) { ...s, phase: Failed, pending: false }
        else {
          ...s, phase: Loading(attempt + 1), pending: true,
          seen: { ...s.seen, commands: s.seen.commands.append(LoadState) },
        }
      | Active(c) => match c.storing {
        | NotStoring => s
        | InProgress(entry) =>
          if (entry.attempt >= ATTEMPTS) { ...s, phase: Failed, pending: false }
          else storeAgain(s, c, entry.attempt + 1)
      }
      | _ => s
    }

  // fraktor-added: whether a message or a confirmation has no qualifier.
  pure def isUnqualified(qualifier: Qualifier): bool = match qualifier {
    | NoQualifier => true
    | Named => false
  }

  // fraktor-added: whether a message is stored, or was stored and confirmed.
  pure def isStored(s: State, seqNr: int): bool = or {
    seqNr <= s.queue.highestConfirmedSeqNr,
    s.queue.unconfirmed.indices().exists(i => s.queue.unconfirmed[i].seqNr == seqNr),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:246-248
  // The controller still has every complete message that nobody confirmed.
  pure def keepsWhatIsStored(s: State, c: Controller): bool = {
    // Check membership as each message ends. A new first chunk discards any unfinished prefix
    // just as cleanup does, without constructing a second symbolic queue for every transition.
    val checked = s.queue.unconfirmed.foldl({ complete: true, partial: true }, (ok, sent) => {
      val present = sent.seqNr >= c.currentSeqNr or
        c.unconfirmed.indices().exists(j => c.unconfirmed[j].seqNr == sent.seqNr)
      val throughHere = (sent.isFirstChunk or ok.partial) and present
      {
        complete: ok.complete and (sent.isLastChunk implies throughHere),
        partial: sent.isLastChunk or throughHere,
      }
    })
    c.supportResend implies checked.complete
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:563-568
  pure def isStoringTheNext(c: Controller): bool =
    match c.storing {
      | NotStoring => true
      | InProgress(entry) => and {
        c.requested == entry.hadDemand,
        not(entry.hadDemand) implies (c.remainingChunks.length() == 1 and c.remainingChunks[0].begins),
        entry.seqNr == c.currentSeqNr,
        c.remainingChunks.length() > 0 and c.remainingChunks[0].seqNr == entry.seqNr,
        1 <= entry.attempt and entry.attempt <= ATTEMPTS,
      }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:55
  action init: bool = {
    nondet content = Set(EmptyQueue, TwoUnconfirmed, PartialMessage, NothingUnconfirmed).oneOf()
    initWith(content)
  }

  // fraktor-added: starts a controller with a given queue.
  action initWith(content: Content): bool = state' = started(queueWith(content))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:281-292
  action producerStarts: bool = all {
    not(state.hasProducer),
    state.phase != Failed,
    state' = activateIfReady({ ...quiet(state), hasProducer: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:275-280
  action consumerRegisters: bool = all {
    not(state.hasConsumer),
    state.phase != Failed,
    state' = activateIfReady({ ...quiet(state), hasConsumer: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:293-299
  action queueAnswers: bool = all { answers(state), state' = answered(quiet(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:84-89
  // The queue has the message, but its answer does not arrive.
  action answerIsLost: bool = all {
    answers(state),
    val s = quiet(state)
    state' = { ...s, queue: queueAfter(s), pending: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:37-46
  // The queue fails and starts again, and forgets the command that it had.
  action queueRestarts: bool = all {
    state.phase != Failed,
    val s = quiet(state)
    state' = { ...s, queue: cleanupPartialChunkedMessages(s.queue), pending: false },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:300-313
  action queueTimesOut: bool = all { isWaiting(state.phase), state' = timedOut(quiet(state)) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:839-840
  // ProducerControllerImpl.scala:314-315 is the same before the controller starts.
  action queueStops: bool = all {
    state.phase != Failed,
    state' = { ...quiet(state), phase: Failed, pending: false },
  }

  // fraktor-added: a new controller starts with what the queue has.
  action controllerIsReplaced: bool = state' = started(state.queue)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:773-807
  action producerSends(count: int, ack: bool): bool = all {
    accepts(state.phase, count),
    state' = whenActive(quiet(state), (s, c) => receiveMessage(s, c, count, ack)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:449-455
  // Reuse the producer's last send reference once its window has run out.
  action sendWithoutDemand: bool = all {
    match state.phase {
      | Active(c) => and {
        not(c.requested), c.currentSeqNr > c.requestedSeqNr, c.currentSeqNr <= LAST,
        c.remainingChunks.length() == 0, c.storing == NotStoring,
      }
      | _ => false
    },
    state' = whenActive(quiet(state), (s, c) => receiveMessage(s, c, 1, false)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:696-712
  // Register during storage of a new message, or with complete messages in flight.
  action replaceConsumer: bool = all {
    match state.phase {
      | Active(c) => and {
        c.registration == Original, c.supportResend,
        if (c.unconfirmed.length() == 0)
          c.storing != NotStoring and c.remainingChunks[0].begins and c.firstSeqNr < c.currentSeqNr
        else c.unconfirmed.length() >= 2 and c.remainingChunks.length() == 0,
      }
      | _ => false
    },
    state' = whenActive(quiet(state), (s, c) =>
      if (c.unconfirmed.length() == 0)
        active(s, { ...c, firstSeqNr: c.currentSeqNr, registration: Replacement })
      else {
        val first = { ...c.unconfirmed[0], isFirst: true }
        val registered = { ...c, firstSeqNr: first.seqNr, registration: Holding, unconfirmed: c.unconfirmed.replaceAt(0, first) }
        send(active(s, registered), first)
      }),
  }

  // fraktor-added: the replaced consumer confirms the last complete message. Its window still
  // applies, but the confirmation must not advance the durable queue (#2394).
  action lateConfirmation: bool = {
    nondet byRequest = Set(false, true).oneOf()
    all {
      match state.phase {
        | Active(c) => and {
          c.registration == Holding, c.remainingChunks.length() == 0, c.unconfirmed.length() >= 2,
          c.unconfirmed[c.unconfirmed.length() - 1].ends,
        }
        | _ => false
      },
      state' = whenActive(quiet(state), (s, c) => {
        val confirmation = c.confirmedSeqNr
        if (byRequest) receiveRequest(s, c, confirmation, LAST + 1, true, false)
        else receiveAck(s, c, confirmation)
      }),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:686-694
  // A message that is being stored is not asked for again.
  action producerStartsAgain: bool = all {
    isActive(state.phase),
    state' = whenActive(quiet(state), (s, c) =>
      if (c.requested and c.remainingChunks.length() == 0) ask(s, c.currentSeqNr, c.confirmedSeqNr) else s),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:815-816
  // A consumer controller without resending never starts to resend.
  action requestArrives(seqNr: int, upTo: int, supportResend: bool, viaTimeout: bool): bool = all {
    canConfirm(state, seqNr),
    supportResend implies canResend(state.phase),
    state' = whenActive(quiet(state), (s, c) => receiveRequest(s, c, seqNr, upTo, supportResend, viaTimeout)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:818-819
  action ackArrives(seqNr: int): bool = all {
    canConfirm(state, seqNr),
    state' = whenActive(quiet(state), (s, c) => receiveAck(s, c, seqNr)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:200
  action anySent: bool = {
    nondet count = 1.to(3).oneOf()
    nondet ack = Set(false, true).oneOf()
    producerSends(count, ack)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:210
  action anyRequest: bool = {
    nondet seqNr = 0.to(LAST).filter(n => canConfirm(state, n)).oneOf()
    nondet upTo = 1.to(LAST + 1).filter(n => n >= seqNr).oneOf()
    nondet supportResend = Set(false, true).oneOf()
    nondet viaTimeout = Set(false, true).oneOf()
    requestArrives(seqNr, upTo, supportResend, viaTimeout)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:134
  action anyAck: bool = {
    nondet seqNr = 1.to(LAST).filter(n => canConfirm(state, n)).oneOf()
    ackArrives(seqNr)
  }

  // fraktor-added: the two sides connect, and the queue does its work.
  action proceeds: bool = any { producerStarts, consumerRegisters, queueAnswers }

  // fraktor-added: the two sides use an active controller.
  action isUsed: bool = any { producerStartsAgain, anyRequest, anyAck }

  // fraktor-added: give the less common inputs their own weight when generating walks.
  action interrupted: bool = any { sendWithoutDemand, replaceConsumer, lateConfirmation }

  // fraktor-added: the queue does not answer.
  action queueIsSilent: bool = any { answerIsLost, queueTimesOut }

  // fraktor-added: the queue or the controller ends.
  action somethingEnds: bool = any { queueRestarts, queueStops, controllerIsReplaced }

  // fraktor-added: next-state relation of the contract. The replays play it from `init`. The simulator picks a group
  // before it picks an action. Without the groups most walks end the controller before it stores a message.
  action walk: bool = any { proceeds, anySent, isUsed, interrupted, any { queueIsSilent, any { proceeds, somethingEnds } } }

  // fraktor-added: `quint verify` starts here. No action reads `seen`.
  action enterCheckpoint: bool = all {
    state.phase == Loading(1),
    not(state.hasProducer),
    any { state' = READY_TO_LOAD, state' = TWO_IN_FLIGHT, state' = STORING_A_CHUNK },
  }

  // fraktor-added: one of the checkpoints, and then any action.
  action step: bool = any { enterCheckpoint, proceeds, anySent, isUsed, interrupted, queueIsSilent, somethingEnds }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:570-577
  val nothingLeavesBeforeItIsStored: bool = and {
    state.seen.replies.indices().forall(i => isStored(state, state.seen.replies[i])),
    state.seen.sent.indices().forall(i =>
      state.seen.sent[i].ends implies isStored(state, state.seen.sent[i].seqNr)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:552-557
  val controllerAgreesWithTheQueue: bool =
    match state.phase {
      | Active(c) => and {
        c.confirmedSeqNr == state.queue.highestConfirmedSeqNr,
        keepsWhatIsStored(state, c),
        isStoringTheNext(c),
      }
      | Loading(attempt) => 1 <= attempt and attempt <= ATTEMPTS
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:556
  // Only a work pulling controller uses qualifiers.
  val nothingHasAQualifier: bool = and {
    state.queue.confirmedSeqNr.keys().forall(isUnqualified),
    state.queue.unconfirmed.indices().forall(i => isUnqualified(state.queue.unconfirmed[i].qualifier)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:405-447
  val invariant: bool = and {
    nothingLeavesBeforeItIsStored,
    controllerAgreesWithTheQueue,
    nothingHasAQualifier,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:55-90
  run unconfirmedMessagesAreSentAgainTest = initWith(TwoUnconfirmed)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .expect(state.seen.demand == NoDemand and state.seen.sent.length() == 1)
    .expect(state.seen.sent[0] == { seqNr: 3, isFirst: true, begins: true, ends: true, ack: false })
    .then(requestArrives(3, 13, true, false))
    .expect(state.seen.sent.length() == 1 and state.seen.sent[0].seqNr == 4)
    .expect(state.seen.demand == RequestNext({ currentSeqNr: 5, confirmedSeqNr: 3 }))
    .then(producerSends(1, false)).expect(state.seen.sent == [])
    .then(queueAnswers).expect(state.seen.sent[0].seqNr == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:92-145
  run confirmationsAreStoredTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .expect(state.seen.demand == RequestNext({ currentSeqNr: 1, confirmedSeqNr: 0 }))
    .then(producerSends(1, false)).then(queueAnswers)
    .expect(state.queue.unconfirmed == [whole(1)] and state.queue.currentSeqNr == 2)
    .then(requestArrives(1, 10, true, false))
    .expect(state.queue.highestConfirmedSeqNr == 1 and state.queue.unconfirmed == [])
    .then(producerSends(1, true)).then(queueAnswers).then(producerSends(1, true)).then(queueAnswers)
    .then(producerSends(1, true)).then(queueAnswers)
    .then(ackArrives(3))
    .expect(state.seen.commands == [StoreMessageConfirmed(3)])
    .expect(state.queue.highestConfirmedSeqNr == 3 and state.queue.unconfirmed.length() == 1)
    .expect(state.queue.currentSeqNr == 5 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:147-174
  run replyFollowsTheStorageTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(1, true)).expect(state.seen.replies == [])
    .then(queueAnswers).expect(state.seen.replies == [1] and state.seen.sent[0].ack)
    .then(requestArrives(1, 10, true, false)).expect(state.seen.replies == [])
    .then(producerSends(1, true)).then(queueAnswers)
    .expect(state.seen.replies == [2] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:176-227
  run chunksAreStoredOneByOneTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(3, false)).then(queueAnswers)
    .expect(state.queue.currentSeqNr == 2 and state.seen.sent.length() == 1 and state.seen.commands == [])
    .then(requestArrives(0, 10, true, false)).expect(state.seen.commands.length() == 1)
    .then(queueAnswers).expect(state.seen.sent[0].seqNr == 2 and state.seen.commands.length() == 1)
    .then(queueAnswers).expect(state.seen.sent[0].seqNr == 3 and state.seen.sent[0].ends)
    .expect(state.queue.currentSeqNr == 4 and state.queue.unconfirmed.length() == 3 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:229-292
  run incompleteMessageIsNotSentAgainTest = initWith(PartialMessage)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .expect(state.seen.sent.length() == 1 and state.seen.sent[0].seqNr == 3)
    .then(requestArrives(0, 10, true, false)).expect(state.seen.sent == [])
    .expect(state.seen.demand == RequestNext({ currentSeqNr: 4, confirmedSeqNr: 0 }))
    .then(producerSends(1, false)).then(queueAnswers)
    .expect(state.seen.sent[0].seqNr == 4 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:294-324
  run restartWithoutUnconfirmedMessagesTest = initWith(NothingUnconfirmed)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .expect(state.seen.demand == RequestNext({ currentSeqNr: 5, confirmedSeqNr: 4 }))
    .then(producerSends(1, false)).then(queueAnswers)
    .expect(state.seen.sent[0].seqNr == 5 and state.seen.sent[0].isFirst and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:300-313
  run loadGivesUpTest = initWith(EmptyQueue)
    .then(queueTimesOut).expect(state.phase == Loading(2) and state.seen.commands == [LoadState])
    .then(queueTimesOut).then(queueAnswers).expect(state.phase == Loaded)
    .then(controllerIsReplaced).then(queueTimesOut).then(queueTimesOut).then(queueTimesOut)
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:588-604
  // The queue has the message already when the controller stores it again.
  run lostAnswerDoesNotStoreTwiceTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(1, true)).then(answerIsLost).then(queueTimesOut)
    .expect(state.seen.commands.length() == 1 and state.queue.unconfirmed.length() == 1)
    .then(queueAnswers)
    .expect(state.queue.unconfirmed.length() == 1 and state.seen.replies == [1] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:605-638
  run chunksAreStoredAgainFromTheFirstTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(requestArrives(0, 10, true, false))
    .then(producerSends(3, true)).then(queueAnswers).then(queueRestarts).then(queueTimesOut)
    .expect(state.seen.commands == [
      StoreMessageSent({ seqNr: 1, isFirst: true, begins: true, ends: false, ack: false })])
    .then(queueAnswers).then(queueAnswers).then(queueAnswers)
    .expect(state.queue.unconfirmed.length() == 3 and state.seen.replies == [3] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:590-594
  run storeGivesUpTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(1, false)).then(queueTimesOut).then(queueTimesOut).then(queueTimesOut)
    .expect(state.phase == Failed and state.queue == EMPTY and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:610-611
  // Without resending the controller does not have the first chunk any more.
  run withoutTheFirstChunkTheControllerFailsTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(requestArrives(0, 10, false, false))
    .then(producerSends(2, false)).then(queueAnswers).then(queueTimesOut)
    .expect(state.phase == Failed and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:686-694
  run newProducerWaitsForTheStorageTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(requestArrives(0, 10, true, false)).then(producerSends(1, false))
    .then(producerStartsAgain).expect(state.seen.demand == NoDemand)
    .then(queueAnswers).expect(state.seen.demand == RequestNext({ currentSeqNr: 2, confirmedSeqNr: 0 }))
    .then(producerStartsAgain).expect(state.seen.demand == RequestNext({ currentSeqNr: 2, confirmedSeqNr: 0 }))
    .expect(invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableProducerControllerSpec.scala:229-231
  run messagesSurviveTheControllerTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(requestArrives(0, 10, true, false))
    .then(producerSends(1, true)).then(queueAnswers)
    .then(producerSends(2, false)).then(queueAnswers).then(queueStops)
    .then(controllerIsReplaced).then(consumerRegisters).then(queueAnswers).then(producerStarts)
    .expect(state.seen.sent.length() == 1 and state.seen.sent[0].seqNr == 1 and state.seen.sent[0].isFirst)
    .then(requestArrives(1, 10, true, false))
    .expect(state.seen.demand == RequestNext({ currentSeqNr: 2, confirmedSeqNr: 1 }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:449-455
  run noDemandFailsAfterStorageTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(1, false)).then(queueAnswers)
    .then(sendWithoutDemand).expect(state.pending and isActive(state.phase) and invariant)
    .then(requestArrives(0, 3, true, false)).expect(state.seen.demand == NoDemand and invariant)
    .then(queueAnswers).expect(state.queue.unconfirmed == [whole(1), whole(2)])
    .expect(state.phase == Failed and state.seen.sent == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:696-712
  run replacementDuringStorageTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(producerSends(1, false)).then(queueAnswers).then(requestArrives(1, 4, true, false))
    .then(producerSends(2, true)).then(replaceConsumer).then(queueAnswers)
    .expect(state.seen.sent[0].isFirst and invariant)
    .then(queueAnswers).expect(not(state.seen.sent[0].isFirst) and invariant)

  // fraktor-added: the queue retains the messages for the replacement until it confirms them (#2394).
  run staleConfirmationTest = initWith(TwoUnconfirmed)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers)
    .then(replaceConsumer).then(lateConfirmation)
    .expect(state.seen.commands == [] and state.queue == queueWith(TwoUnconfirmed) and invariant)
    .then(ackArrives(3)).expect(state.seen.commands == [StoreMessageConfirmed(3)] and invariant)

  // fraktor-added: a walk reaches `READY_TO_LOAD`.
  run readyToLoadCheckpointTest = initWith(TwoUnconfirmed).then(producerStarts).then(consumerRegisters)
    .expect(quiet(state) == READY_TO_LOAD and invariant)

  // fraktor-added: a walk reaches `TWO_IN_FLIGHT`.
  run twoInFlightCheckpointTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers).then(requestArrives(0, 4, true, false))
    .then(producerSends(1, false)).then(queueAnswers).then(producerSends(1, true)).then(queueAnswers)
    .expect(quiet(state) == TWO_IN_FLIGHT and invariant)

  // fraktor-added: a walk reaches `STORING_A_CHUNK`.
  run storingAChunkCheckpointTest = initWith(EmptyQueue)
    .then(producerStarts).then(consumerRegisters).then(queueAnswers).then(requestArrives(0, 4, true, false))
    .then(producerSends(3, true)).then(queueAnswers)
    .expect(quiet(state) == STORING_A_CHUNK and invariant)

  // fraktor-added: every action from a checkpoint, by simulation.
  run stepFromCheckpointTest = init.then(enterCheckpoint).then(walk).expect(invariant)

  // fraktor-added: walks of the contract.
  run walkKeepsTheInvariantTest = init
    .then(20.reps(_ => all { assert(invariant), any { walk, state' = started(EMPTY) } }))
    .expect(invariant)
}
