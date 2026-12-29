// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A work pulling producer controller: workers come and go through the receptionist, each message goes to one
// worker with demand, and what a worker did not confirm goes to another worker when it leaves (#434).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:125-275, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:302-396, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:398-527, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:529-622, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:624-702, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:405-447, actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:463-560
// spec: actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:58-285, actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:76-406
// Differences: none.
//
// The controller has one mailbox, and one action handles one message. An action of the environment needs an empty
// mailbox, so what follows from it comes in the steps `proceeds`, and a replay compares whenever `mail` is empty.
//
// A worker is known by the number of its registration, which stands for the random part of the `outKey`. The
// producer controller of a worker is part of its `Out`. Its messages have no chunks and it has no durable queue,
// and a consumer controller confirms only what it has received. What the producer controller sends again by
// itself and `Resend` are in `typed_delivery_retry_contract.qnt`.
//
// The random choice between workers is `draw`. No more than two workers are registered, so `draw` tells which one.
// The queue is the one of the Pekko tests. A command that timed out is lost, so the queue does not handle it later.
// `durable_producer_queue_contract.qnt` has the rest of the state of the queue.
//
// Replays use `init` and `walk`. Verification checks two steps from `init`. Each step can take any action
// of `walk`, or enter a checkpoint before the producer starts. The scenarios below reach all three checkpoints.
module work_pulling_producer_controller_contract {
  // fraktor-added: messages that the stash holds, `buffer-size` of the model.
  pure val BUFFER: int = 3

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:212
  // The same file at line 681.
  // `durable-queue.retry-attempts` of the model.
  pure val ATTEMPTS: int = 2

  // fraktor-added: the last message of a walk.
  pure val LAST_JOB: int = 12

  // fraktor-added: the last registration of a walk.
  pure val LAST_WORKER: int = 5

  // fraktor-added: nothing happened yet in this step.
  pure val NOTHING_SEEN: Seen = { commands: [], sent: [], requests: 0, replies: [], stats: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:73-75
  pure val EMPTY: Queue = { currentSeqNr: 1, highestConfirmedSeqNr: 0, unconfirmed: [] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:81-89
  pure val TWO_UNCONFIRMED: Queue = {
    currentSeqNr: 5, highestConfirmedSeqNr: 2,
    unconfirmed: [
      { seqNr: 3, job: 3, ack: false, qualifier: NoQualifier },
      { seqNr: 4, job: 4, ack: false, qualifier: NoQualifier },
    ],
  }

  // fraktor-added: checkpoint of `quint verify`, one worker has two messages and another one has demand.
  pure val TWO_WORKERS: State = {
    isDurable: false, queue: EMPTY, hasProducer: true, wasAsked: true, stash: [], mail: [], draw: 0,
    registered: Set(1, 2), lastWorker: 2, lastJob: 6, open: Set(5, 6), seen: NOTHING_SEEN,
    phase: Active({
      currentSeqNr: 1, workers: Set(1, 2), storing: [], requested: true,
      out: [
        {
          worker: 1, seqNr: 3, through: 3, confirmed: 0, hasDemand: true,
          unconfirmed: [
            { totalSeqNr: 1, outSeqNr: 1, job: 5, reply: true, isExpired: false },
            { totalSeqNr: 1, outSeqNr: 2, job: 6, reply: false, isExpired: false },
          ],
        },
        { worker: 2, seqNr: 1, through: 1, confirmed: 0, hasDemand: true, unconfirmed: [] },
      ],
    }),
  }

  // fraktor-added: checkpoint of `quint verify`, a message goes from a worker that left to another one through the storage.
  pure val HANDING_OVER: State = {
    isDurable: true, hasProducer: true, wasAsked: true, stash: [], mail: [], draw: 0,
    queue: {
      currentSeqNr: 2, highestConfirmedSeqNr: 0,
      unconfirmed: [{ seqNr: 1, job: 5, ack: false, qualifier: OfWorker(1) }],
    },
    registered: Set(2), lastWorker: 2, lastJob: 5, open: Set(5), seen: NOTHING_SEEN,
    phase: Active({
      currentSeqNr: 3, workers: Set(2), requested: true,
      storing: [{
        seqNr: 2, job: 5, ack: false, worker: 2, attempt: 1, isWaiting: true,
        handOver: From({ qualifier: OfWorker(1), seqNr: 1 }),
      }],
      out: [{ worker: 2, seqNr: 1, through: 1, confirmed: 0, hasDemand: true, unconfirmed: [] }],
    }),
  }

  // fraktor-added: checkpoint of `quint verify`, two messages come back from a worker that left.
  pure val COMING_BACK: State = {
    isDurable: false, queue: EMPTY, hasProducer: true, wasAsked: true, stash: [], draw: 0,
    mail: [Arrives(Returned({ job: 5, ack: true })), Arrives(Returned({ job: 6, ack: false }))],
    registered: Set(2), lastWorker: 2, lastJob: 6, open: Set(5, 6), seen: NOTHING_SEEN,
    phase: Active({
      currentSeqNr: 1, workers: Set(2), storing: [], requested: true,
      out: [{ worker: 2, seqNr: 1, through: 1, confirmed: 0, hasDemand: true, unconfirmed: [] }],
    }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:86
  // The name of the producer controller of a worker.
  type Qualifier = NoQualifier | OfWorker(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:144-166
  type MessageSent = { seqNr: int, job: int, ack: bool, qualifier: Qualifier }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:76-81
  type Queue = { currentSeqNr: int, highestConfirmedSeqNr: int, unconfirmed: List[MessageSent] }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:111
  type HandOver = NoHandOver | From({ qualifier: Qualifier, seqNr: int })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:113-123
  // What the stash can hold. `Fresh` and `Returned` are `Msg` with `wasStashed` false and true.
  type Message =
    | Fresh({ job: int, ack: bool })
    | Returned({ job: int, ack: bool })
    | Resent({ job: int, qualifier: Qualifier, seqNr: int })
    | CurrentWorkers(Set[int])
    | GetWorkerStats

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:63-78
  type Mail =
    | Arrives(Message)
    | WorkerRequestNext({ worker: int, confirmed: int })
    | Ack({ worker: int, seqNr: int })
    | StoreMessageSentFailed(int)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:89-93
  // `isExpired` tells that the ask for its confirmation has timed out.
  type Unconfirmed = { totalSeqNr: int, outSeqNr: int, job: int, reply: bool, isExpired: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:80-87
  // With the state of the producer controller: the sequence of its next message, and the last one that its
  // consumer controller requested and confirmed.
  type Out = {
    worker: int, seqNr: int, through: int, confirmed: int, hasDemand: bool, unconfirmed: List[Unconfirmed],
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:99-111
  // A message that is not stored yet, with its preselected worker. `isWaiting` is true until the queue has
  // handled the command.
  type Storing = {
    seqNr: int, job: int, ack: bool, worker: int, handOver: HandOver, attempt: int, isWaiting: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:95-107
  type Controller = {
    currentSeqNr: int, workers: Set[int], out: List[Out], storing: List[Storing], requested: bool,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:184-233
  type Phase = Loading({ attempt: int, isWaiting: bool }) | Loaded | Active(Controller) | Failed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:401-412
  type Choice = Nobody | Chosen(int)

  // fraktor-added: a command that the queue got. A confirmation shows in the state of the queue.
  type Command = LoadState | StoreMessageSent(MessageSent)

  // fraktor-added: a message that a worker got.
  type Sent = { worker: int, seqNr: int, job: int, isFirst: bool }

  // fraktor-added: what the environment of the controller sees until the controller waits for it again.
  type Seen = { commands: List[Command], sent: List[Sent], requests: int, replies: List[int], stats: List[int] }

  // fraktor-added: `open` has every message that was accepted and that no worker has confirmed.
  type State = {
    isDurable: bool, queue: Queue, hasProducer: bool, wasAsked: bool, phase: Phase, stash: List[Message],
    mail: List[Mail], draw: int, registered: Set[int], lastWorker: int, lastJob: int, open: Set[int], seen: Seen,
  }

  // fraktor-added: which controller starts, and what its queue has.
  type Content = NoQueue | EmptyQueue | TwoUnconfirmed

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:83-85
  pure def addMessageSent(queue: Queue, sent: MessageSent): Queue =
    { ...queue, currentSeqNr: sent.seqNr + 1, unconfirmed: queue.unconfirmed.append(sent) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/DurableProducerQueue.scala:87-98
  pure def confirmedAt(queue: Queue, seqNr: int, qualifier: Qualifier): Queue = {
    ...queue,
    highestConfirmedSeqNr: if (queue.highestConfirmedSeqNr > seqNr) queue.highestConfirmedSeqNr else seqNr,
    unconfirmed: queue.unconfirmed.select(sent => sent.qualifier != qualifier or sent.seqNr > seqNr),
  }

  // fraktor-added: every job of a list of stored messages.
  pure def jobsOf(queue: Queue): Set[int] = queue.unconfirmed.indices().map(i => queue.unconfirmed[i].job)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:125-157
  // The receptionist answers the subscription with the workers that are there. Without a queue there is
  // nothing to wait for.
  pure def started(isDurable: bool, queue: Queue, registered: Set[int], lastWorker: int, lastJob: int): State = {
    isDurable: isDurable, queue: queue, hasProducer: false, wasAsked: false,
    phase: if (isDurable) Loading({ attempt: 1, isWaiting: true }) else Loaded,
    stash: [CurrentWorkers(registered)], mail: [], draw: 0,
    registered: registered, lastWorker: lastWorker, lastJob: lastJob, open: jobsOf(queue),
    seen: { ...NOTHING_SEEN, commands: if (isDurable) [LoadState] else [] },
  }

  // fraktor-added: the start of a walk.
  pure def startedWith(content: Content, isEarly: bool): State = {
    val registered = if (isEarly) Set(1) else Set()
    val lastWorker = if (isEarly) 1 else 0
    match content {
      | NoQueue => started(false, EMPTY, registered, lastWorker, 4)
      | EmptyQueue => started(true, EMPTY, registered, lastWorker, 4)
      | TwoUnconfirmed => started(true, TWO_UNCONFIRMED, registered, lastWorker, 4)
    }
  }

  // fraktor-added: forgets what the last action showed.
  pure def quiet(s: State): State = { ...s, draw: 0, seen: NOTHING_SEEN }

  // fraktor-added: installs the controller.
  pure def active(s: State, c: Controller): State = { ...s, phase: Active(c) }

  // fraktor-added: a controller that has failed handles nothing any more.
  pure def failed(s: State): State = { ...s, phase: Failed, mail: [], stash: [] }

  // fraktor-added: whether the controller has failed.
  pure def hasFailed(s: State): bool = match s.phase { | Failed => true | _ => false }

  // fraktor-added: the message comes behind the others in the mailbox.
  pure def posted(s: State, message: Mail): State = { ...s, mail: s.mail.append(message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:354-358
  pure def tellRequestNext(s: State): State =
    { ...s, wasAsked: true, seen: { ...s.seen, requests: s.seen.requests + 1 } }

  // fraktor-added: the producer gets the reply for a job.
  pure def replied(s: State, job: int): State = { ...s, seen: { ...s.seen, replies: s.seen.replies.append(job) } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:236-239
  pure def stashed(s: State, message: Message): State =
    if (s.stash.length() >= BUFFER) failed(s) else { ...s, stash: s.stash.append(message) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:398-399
  pure def workersWithDemand(c: Controller): int =
    c.out.foldl(0, (count, o) => if (o.hasDemand) count + 1 else count)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:402
  pure def isPreselected(c: Controller, worker: int): bool =
    c.storing.foldl(false, (found, entry) => found or entry.worker == worker)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:401-405
  pure def eligible(c: Controller): List[int] =
    c.out.foldl([], (found, o) =>
      if (o.hasDemand and not(isPreselected(c, o.worker))) found.append(o.worker) else found)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:406-411
  pure def selectWorker(c: Controller, draw: int): Choice = {
    val workers = eligible(c)
    if (workers.length() == 0) Nobody else Chosen(workers[draw % workers.length()])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:360-389
  // The combination that Pekko calls invalid is refused before.
  pure def isAskedAgain(requested: bool, wasStashed: bool, hasMoreDemand: bool, isStashEmpty: bool): bool =
    if (requested) not(wasStashed) and hasMoreDemand
    else wasStashed and hasMoreDemand and isStashEmpty

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:342-391
  // The producer controller of the worker sends the message, and asks for the next one when its consumer
  // controller has requested more (ProducerControllerImpl.scala:405-447).
  pure def delivered(
    s: State, c: Controller, o: Out, entry: { totalSeqNr: int, job: int, reply: bool }, wasStashed: bool
  ): State = {
    val asks = isAskedAgain(c.requested, wasStashed, workersWithDemand(c) >= 2, s.stash.length() == 0)
    val changed = {
      ...o, seqNr: o.seqNr + 1, hasDemand: false,
      unconfirmed: o.unconfirmed.append({
        totalSeqNr: entry.totalSeqNr, outSeqNr: o.seqNr, job: entry.job, reply: entry.reply, isExpired: false,
      }),
    }
    val piece = { worker: o.worker, seqNr: o.seqNr, job: entry.job, isFirst: o.seqNr == 1 }
    val sent = active({ ...s, seen: { ...s.seen, sent: s.seen.sent.append(piece) } }, {
      ...c, requested: asks or (c.requested and wasStashed),
      out: c.out.foldl([], (outs, other) => outs.append(if (other.worker == o.worker) changed else other)),
    })
    val asked = if (asks) tellRequestNext(sent) else sent
    if (o.seqNr < o.through)
      posted(asked, WorkerRequestNext({ worker: o.worker, confirmed: o.confirmed }))
    else asked
  }

  // fraktor-added: what `change` makes of the state of a worker, and `s` when the worker has left.
  pure def withWorker(s: State, c: Controller, worker: int, change: (Out) => State): State = {
    val found = c.out.foldl([], (last, o) => if (o.worker == worker) [o] else last)
    if (found.length() == 0) s else change(found[0])
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:304-340
  // A message that waited already does not answer the open request.
  pure def onMessage(s: State, c: Controller, choice: Choice, job: int, ack: bool, wasStashed: bool): State =
    if (not(c.requested) and not(wasStashed)) failed(s)
    else match choice {
      | Chosen(worker) => withWorker(s, c, worker, o =>
          delivered(s, c, o, { totalSeqNr: c.currentSeqNr, job: job, reply: ack }, wasStashed))
      | Nobody =>
        stashed(active(s, { ...c, requested: c.requested and wasStashed }), Returned({ job: job, ack: ack }))
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:694-702
  pure def commandOf(entry: Storing): Command = StoreMessageSent({
    seqNr: entry.seqNr, job: entry.job, ack: entry.ack, qualifier: OfWorker(entry.worker),
  })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:414-468
  // The worker is known before the storage, because its qualifier is stored with the message.
  pure def beforeDurableQueue(
    s: State, c: Controller, choice: Choice, work: { job: int, ack: bool }, from: HandOver, message: Message
  ): State =
    match choice {
      | Chosen(worker) => {
        val entry = {
          seqNr: c.currentSeqNr, job: work.job, ack: work.ack, worker: worker, handOver: from, attempt: 1, isWaiting: true,
        }
        active(
          { ...s, seen: { ...s.seen, commands: s.seen.commands.append(commandOf(entry)) } },
          { ...c, currentSeqNr: c.currentSeqNr + 1, storing: c.storing.append(entry) })
      }
      | Nobody => stashed(s, message)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:568-614
  // The first listing has at most one worker. Each later listing records one registration or departure,
  // even when the stash holds several listings. One append per registration keeps the symbolic worker
  // and mailbox lists independent of LAST_WORKER.
  pure def receiveCurrentWorkers(s: State, c: Controller, current: Set[int]): State = {
    val added = current.exclude(c.workers).fold(Nobody, (_, worker) => Chosen(worker))
    match added {
      | Chosen(worker) => {
        val out = c.out.append({
          worker: worker, seqNr: 1, through: 1, confirmed: 0, hasDemand: false, unconfirmed: [],
        })
        posted(active(s, { ...c, workers: current, out: out }), WorkerRequestNext({ worker: worker, confirmed: 0 }))
      }
      | Nobody => {
        val retained = c.out.select(o => current.contains(o.worker))
        val mail = c.out.foldl(s.mail, (acc, o) =>
          if (current.contains(o.worker)) acc
          else o.unconfirmed.foldl(acc, (done, u) => done.append(Arrives(
            if (s.isDurable) Resent({ job: u.job, qualifier: OfWorker(o.worker), seqNr: u.totalSeqNr })
            else Returned({ job: u.job, ack: u.reply })))))
        active({ ...s, mail: mail }, { ...c, workers: current, out: retained })
      }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:624-657
  // Before Start and LoadStateReply have both arrived, only listings and stats requests enter the stash
  // (WorkPullingProducerControllerImpl.scala:229-232).
  pure def receivedNotice(s: State, message: Message): State =
    match s.phase {
      | Active(c) => match message {
        | CurrentWorkers(current) => receiveCurrentWorkers(s, c, current)
        | GetWorkerStats => { ...s, seen: { ...s.seen, stats: s.seen.stats.append(c.workers.size()) } }
        | _ => s
      }
      | Failed => s
      | _ => stashed(s, message)
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:624-638
  // Once active, only jobs wait for demand or return through Arrives.
  pure def receivedWork(s: State, message: Message): State =
    match s.phase {
      | Active(c) => {
        val choice = selectWorker(c, s.draw)
        match message {
          | Fresh(m) =>
            if (s.isDurable) beforeDurableQueue(s, c, choice, m, NoHandOver, message)
            else onMessage(s, c, choice, m.job, m.ack, false)
          | Returned(m) => onMessage(s, c, choice, m.job, m.ack, true)
          | Resent(m) =>
            beforeDurableQueue(s, c, choice, { job: m.job, ack: false },
              From({ qualifier: m.qualifier, seqNr: m.seqNr }), message)
          | _ => s
        }
      }
      | _ => s
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:551
  // Every message of the stash gets one turn, and may go back into the stash.
  pure def unstashed(s: State, receive: (State, Message) => State): State =
    s.stash.foldl(s, (acc, message) =>
      if (hasFailed(acc)) acc else receive({ ...acc, stash: acc.stash.tail() }, message))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:503-527
  // The producer gets its reply, or the queue the last sequence of the confirmed messages.
  pure def onAck(s: State, c: Controller, o: Out, seqNr: int): State = {
    val done = o.unconfirmed.select(u => u.outSeqNr <= seqNr)
    val replies = done.foldl(s.seen.replies, (acc, u) => if (u.reply) acc.append(u.job) else acc)
    val queue =
      if (s.isDurable and done.length() > 0)
        confirmedAt(s.queue, done[done.length() - 1].totalSeqNr, OfWorker(o.worker))
      else s.queue
    val changed = { ...o, unconfirmed: o.unconfirmed.select(u => u.outSeqNr > seqNr) }
    active({ ...s, queue: queue, seen: { ...s.seen, replies: replies } }, {
      ...c, out: c.out.foldl([], (outs, other) => outs.append(if (other.worker == o.worker) changed else other)),
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:529-566
  pure def receiveWorkerRequestNext(s: State, c: Controller, o: Out, seqNr: int): State = {
    val acked = onAck(s, c, { ...o, hasDemand: true }, seqNr)
    if (s.stash.length() > 0) unstashed(acked, (acc, m) => receivedWork(acc, m))
    else if (c.requested) acked
    else match acked.phase {
      | Active(now) => tellRequestNext(active(acked, { ...now, requested: true }))
      | _ => acked
    }
  }

  // fraktor-added: what `change` makes of a message that is not stored yet.
  pure def withStoring(s: State, seqNr: int, change: (Controller, Storing) => State): State =
    match s.phase {
      | Active(c) => {
        val found = c.storing.foldl([], (last, entry) => if (entry.seqNr == seqNr) [entry] else last)
        if (found.length() == 0) s else change(c, found[0])
      }
      | _ => s
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:470-490
  // The worker may have left in the meantime. Then the message has to be stored for another one.
  pure def receiveStoreMessageSentCompleted(s: State, c: Controller, entry: Storing): State = {
    val told = if (entry.ack) replied(s, entry.job) else s
    val handed = match entry.handOver {
      | From(old) => { ...told, queue: confirmedAt(told.queue, old.seqNr, old.qualifier) }
      | NoHandOver => told
    }
    val rest = { ...c, storing: c.storing.select(other => other.seqNr != entry.seqNr) }
    val resend = Resent({ job: entry.job, qualifier: OfWorker(entry.worker), seqNr: entry.seqNr })
    withWorker(posted(active(handed, rest), Arrives(resend)), rest, entry.worker, o =>
      delivered(handed, rest, o, { totalSeqNr: entry.seqNr, job: entry.job, reply: false },
        entry.handOver != NoHandOver))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:680-692
  pure def receiveStoreMessageSentFailed(s: State, c: Controller, entry: Storing): State =
    if (entry.attempt >= ATTEMPTS) failed(s)
    else active({ ...s, seen: { ...s.seen, commands: s.seen.commands.append(commandOf(entry)) } }, {
      ...c, storing: c.storing.foldl([], (entries, other) => entries.append(
        if (other.seqNr == entry.seqNr) { ...entry, attempt: entry.attempt + 1, isWaiting: true } else other)),
    })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:624-677
  pure def handled(s: State, message: Mail): State =
    match s.phase {
      | Active(c) => match message {
        | Arrives(m) => receivedWork(s, m)
        | WorkerRequestNext(m) =>
          withWorker(s, c, m.worker, o => receiveWorkerRequestNext(s, c, o, m.confirmed))
        | Ack(m) => withWorker(s, c, m.worker, o => onAck(s, c, o, m.seqNr))
        | StoreMessageSentFailed(seqNr) =>
          withStoring(s, seqNr, (now, entry) => receiveStoreMessageSentFailed(s, now, entry))
      }
      | _ => s
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:168-209
  // The unconfirmed messages of the queue go to the mailbox before the stash is empty.
  pure def activatedIfReady(s: State): State =
    if (s.hasProducer and s.phase == Loaded) {
      val c = { currentSeqNr: s.queue.currentSeqNr, workers: Set(), out: [], storing: [], requested: false }
      val mail = s.queue.unconfirmed.foldl(s.mail, (acc, sent) =>
        acc.append(Arrives(Resent({ job: sent.job, qualifier: sent.qualifier, seqNr: sent.seqNr }))))
      val ready = active({ ...s, mail: mail }, c)
      unstashed(ready, (acc, m) => receivedNotice(acc, m))
    } else s

  // fraktor-added: whether `test` holds for the active controller.
  pure def whenActive(s: State, test: (Controller) => bool): bool =
    match s.phase { | Active(c) => test(c) | _ => false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:616-622
  pure def startedAgain(s: State): State =
    if (whenActive(s, c => c.requested)) tellRequestNext(s) else s

  // fraktor-added: the producer sends the next job.
  pure def produced(s: State, ack: bool): State = {
    val job = s.lastJob + 1
    val accepted = { ...s, lastJob: job, open: s.open.union(Set(job)) }
    receivedWork(accepted, Fresh({ job: job, ack: ack }))
  }

  // fraktor-added: whether `test` holds for a worker that the controller knows.
  pure def knows(s: State, worker: int, test: (Out) => bool): bool =
    whenActive(s, c => c.out.foldl(false, (found, o) => found or (o.worker == worker and test(o))))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:535-560
  // The producer controller of a worker takes a confirmation. The ask of each message is answered unless it has
  // timed out. The other messages are sent again after the first one is confirmed (ProducerControllerImpl.scala:481-484).
  pure def confirmedByWorker(s: State, c: Controller, o: Out, seqNr: int, through: int): State = {
    val mail = o.unconfirmed.foldl(s.mail, (acc, u) =>
      if (u.outSeqNr <= seqNr and u.outSeqNr > o.confirmed and not(u.isExpired))
        acc.append(Ack({ worker: o.worker, seqNr: u.outSeqNr }))
      else acc)
    val sent = o.unconfirmed.foldl(s.seen.sent, (acc, u) =>
      if (seqNr == 1 and u.outSeqNr > 1)
        acc.append({ worker: o.worker, seqNr: u.outSeqNr, job: u.job, isFirst: false })
      else acc)
    val jobs = o.unconfirmed.indices().filter(i => o.unconfirmed[i].outSeqNr <= seqNr).map(i => o.unconfirmed[i].job)
    val changed = { ...o, confirmed: seqNr, through: if (through > o.through) through else o.through }
    active({ ...s, mail: mail, seen: { ...s.seen, sent: sent }, open: s.open.exclude(jobs) }, {
      ...c, out: c.out.foldl([], (outs, other) => outs.append(if (other.worker == o.worker) changed else other)),
    })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:499-521
  pure def requestedByWorker(s: State, worker: int, seqNr: int, through: int): State =
    match s.phase {
      | Active(c) => withWorker(s, c, worker, o => {
          val taken = confirmedByWorker(s, c, o, seqNr, through)
          if (through > o.through and through > o.seqNr and not(o.hasDemand))
            posted(taken, WorkerRequestNext({ worker: worker, confirmed: seqNr }))
          else taken
        })
      | _ => s
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/ProducerControllerImpl.scala:525-533
  pure def ackedByWorker(s: State, worker: int, seqNr: int): State =
    match s.phase {
      | Active(c) => withWorker(s, c, worker, o => confirmedByWorker(s, c, o, seqNr, o.through))
      | _ => s
    }

  // fraktor-added: the sequence of the oldest message that waits at the queue, or 0.
  pure def nextAtQueue(c: Controller): int =
    c.storing.foldl(0, (found, entry) => if (found == 0 and entry.isWaiting) entry.seqNr else found)

  // fraktor-added: whether the queue has a command to handle.
  pure def isQueueBusy(s: State): bool =
    match s.phase {
      | Loading(load) => load.isWaiting
      | Active(c) => nextAtQueue(c) > 0
      | _ => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:74-93
  // The queue handles its next command, and answers when `isHeard`. It ignores a sequence that is too old.
  pure def storedByQueue(s: State, isHeard: bool): State =
    match s.phase {
      | Loading(load) =>
        if (isHeard) activatedIfReady({ ...s, phase: Loaded })
        else { ...s, phase: Loading({ ...load, isWaiting: false }) }
      | Active(c) => withStoring(s, nextAtQueue(c), (now, entry) => {
          val sent = {
            seqNr: entry.seqNr, job: entry.job, ack: entry.ack, qualifier: OfWorker(entry.worker),
          }
          val queue = if (entry.seqNr == s.queue.currentSeqNr) addMessageSent(s.queue, sent) else s.queue
          val answers = entry.seqNr == s.queue.currentSeqNr or entry.seqNr == s.queue.currentSeqNr - 1
          val rest = {
            ...now, storing: now.storing.foldl([], (entries, other) => entries.append(
              if (other.seqNr == entry.seqNr) { ...entry, isWaiting: false } else other)),
          }
          val done = active({ ...s, queue: queue }, rest)
          if (isHeard and answers) receiveStoreMessageSentCompleted(done, rest, entry) else done
        })
      | _ => s
    }

  // fraktor-added: whether an ask of the controller is open.
  pure def isAsking(s: State): bool =
    match s.phase {
      | Loading(_) => true
      | Active(c) => c.storing.length() > 0 or c.out.foldl(false, (asking, o) =>
          o.unconfirmed.foldl(asking, (pending, u) => pending or not(u.isExpired)))
      | _ => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:211-224
  // Every ask of the controller has the same limit in the model, so all of them time out together. A message for
  // a worker stays unconfirmed then (WorkPullingProducerControllerImpl.scala:665-670).
  pure def timedOut(s: State): State =
    match s.phase {
      | Loading(load) =>
        if (load.attempt >= ATTEMPTS) failed(s)
        else {
          ...s, phase: Loading({ attempt: load.attempt + 1, isWaiting: true }),
          seen: { ...s.seen, commands: s.seen.commands.append(LoadState) },
        }
      | Active(c) => {
        val expired = c.out.foldl([], (outs, o) => outs.append({
          ...o, unconfirmed: o.unconfirmed.foldl([], (us, u) => us.append({ ...u, isExpired: true })),
        }))
        val lost = c.storing.foldl([], (entries, entry) => entries.append({ ...entry, isWaiting: false }))
        val mail = c.storing.foldl(s.mail, (acc, entry) => acc.append(StoreMessageSentFailed(entry.seqNr)))
        active({ ...s, mail: mail }, { ...c, out: expired, storing: lost })
      }
      | _ => s
    }

  // fraktor-added: a new controller starts with what the queue has. A worker that is still registered is a new one for it.
  pure def replaced(s: State): State = {
    val isLeft = s.registered.size() > 0
    val lastWorker = if (isLeft) s.lastWorker + 1 else s.lastWorker
    started(s.isDurable, s.queue, if (isLeft) Set(lastWorker) else Set(), lastWorker, s.lastJob)
  }

  // fraktor-added: the job of a message for a worker.
  pure def jobIn(message: Message): Set[int] = match message {
    | Fresh(m) => Set(m.job)
    | Returned(m) => Set(m.job)
    | Resent(m) => Set(m.job)
    | _ => Set()
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:85-92
  // Compare records directly so Apalache need not index three symbolic lists for each comparison.
  pure def storedFor(queue: Queue, worker: int, u: Unconfirmed): bool =
    queue.unconfirmed.foldl(false, (found, sent) => found or and {
      sent.seqNr == u.totalSeqNr,
      sent.job == u.job,
      sent.qualifier == OfWorker(worker),
    })

  // fraktor-added: every job that the controller keeps.
  pure def keptJobs(s: State, c: Controller): Set[int] = {
    val waiting = s.stash.foldl(Set(), (jobs, message) => jobs.union(jobIn(message)))
    val posted_ = s.mail.foldl(waiting, (jobs, message) => match message {
      | Arrives(m) => jobs.union(jobIn(m))
      | _ => jobs
    })
    val storing = c.storing.foldl(posted_, (jobs, entry) => jobs.union(Set(entry.job)))
    c.out.foldl(storing, (jobs, o) => o.unconfirmed.foldl(jobs, (more, u) => more.union(Set(u.job))))
  }

  // fraktor-added: the controller handles its whole mailbox. Only the scenarios use it.
  pure def settled(s: State): State = range(0, 40).foldl(s, (acc, _) =>
    if (acc.mail.length() == 0) acc else handled({ ...acc, mail: acc.mail.tail() }, acc.mail[0]))

  // fraktor-added: a message that a worker got.
  pure def piece(worker: int, seqNr: int, job: int): Sent =
    { worker: worker, seqNr: seqNr, job: job, isFirst: seqNr == 1 }

  // fraktor-added: a message in the queue.
  pure def kept(seqNr: int, job: int, ack: bool, worker: int): MessageSent =
    { seqNr: seqNr, job: job, ack: ack, qualifier: OfWorker(worker) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:78-89
  // A worker may be there before the controller.
  action init: bool = {
    nondet content = Set(NoQueue, EmptyQueue, TwoUnconfirmed).oneOf()
    nondet isEarly = Set(false, true).oneOf()
    initWith(content, isEarly)
  }

  // fraktor-added: starts a controller with a given queue.
  action initWith(content: Content, isEarly: bool): bool = state' = startedWith(content, isEarly)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:624-677
  // The controller handles the next message of its mailbox.
  action proceeds: bool = all {
    state.mail.length() > 0,
    val remaining = { ...state, mail: state.mail.tail() }
    state' = handled(remaining, state.mail[0]),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:185-200
  action producerStarts: bool = all {
    isAtRest, not(state.hasProducer), not(hasFailed(state)),
    state' = activatedIfReady({ ...quiet(state), hasProducer: true }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:244-283
  action producerStartsAgain: bool = all {
    isAtRest, whenActive(state, c => true),
    state' = startedAgain(quiet(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:135-137
  action workerRegisters: bool = all {
    isAtRest, not(hasFailed(state)), state.registered.size() < 2, state.lastWorker < LAST_WORKER,
    val worker = state.lastWorker + 1
    val registered = state.registered.union(Set(worker))
    state' = receivedNotice({ ...quiet(state), registered: registered, lastWorker: worker }, CurrentWorkers(registered)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:124-125
  action workerLeaves(worker: int): bool = all {
    isAtRest, state.registered.contains(worker), not(hasFailed(state)),
    val registered = state.registered.exclude(Set(worker))
    state' = receivedNotice({ ...quiet(state), registered: registered }, CurrentWorkers(registered)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:655-657
  action statsAreAsked: bool = all {
    isAtRest, not(hasFailed(state)),
    state' = receivedNotice(quiet(state), GetWorkerStats),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:59-65
  action producerSends(ack: bool, draw: int): bool = all {
    isAtRest, whenActive(state, c => c.requested), state.lastJob < LAST_JOB,
    state' = produced({ ...quiet(state), draw: draw }, ack),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:313-314
  // The producer uses an old reference once more. Only a controller without a queue refuses that.
  action producerSendsUnasked(ack: bool, draw: int): bool = all {
    isAtRest, whenActive(state, c => not(c.requested)), state.wasAsked, state.lastJob < LAST_JOB,
    state' = produced({ ...quiet(state), draw: draw }, ack),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:109
  // A worker learns the producer controller from its first message.
  action workerRequests(worker: int, seqNr: int, through: int): bool = all {
    isAtRest, knows(state, worker, o => 1 < o.seqNr and o.confirmed <= seqNr and seqNr < o.seqNr),
    state' = requestedByWorker(quiet(state), worker, seqNr, through),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:175
  action workerConfirms(worker: int, seqNr: int): bool = all {
    isAtRest, knows(state, worker, o => o.confirmed <= seqNr and seqNr < o.seqNr),
    state' = ackedByWorker(quiet(state), worker, seqNr),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:202-209
  action queueAnswers(draw: int): bool = all {
    isAtRest, isQueueBusy(state),
    state' = storedByQueue({ ...quiet(state), draw: draw }, true),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/TestDurableProducerQueue.scala:85-88
  // The queue has the message, but its answer does not arrive.
  action answerIsLost: bool = all {
    isAtRest, isQueueBusy(state),
    state' = storedByQueue(quiet(state), false),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:296-297
  action timePasses: bool = all {
    isAtRest, isAsking(state),
    state' = timedOut(quiet(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:672-673
  // WorkPullingProducerControllerImpl.scala:226-227 is the same before the controller is active.
  action queueStops: bool = all {
    isAtRest, state.isDurable, not(hasFailed(state)),
    state' = failed(quiet(state)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:78-117
  action controllerIsReplaced: bool = all {
    isAtRest, state.registered.size() < 2, state.lastWorker < LAST_WORKER,
    state' = replaced(state),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:135-155
  action anySent: bool = {
    nondet ack = Set(false, true).oneOf()
    nondet draw = Set(0, 1).oneOf()
    producerSends(ack, draw)
  }

  // fraktor-added: an unasked message with any reply and any choice.
  action anySentUnasked: bool = {
    nondet ack = Set(false, true).oneOf()
    nondet draw = Set(0, 1).oneOf()
    producerSendsUnasked(ack, draw)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:381
  action anyRequest: bool = {
    nondet worker = state.registered.oneOf()
    nondet seqNr = 0.to(LAST_JOB).filter(n => knows(state, worker, o => o.confirmed <= n and n < o.seqNr)).oneOf()
    nondet more = 1.to(3).oneOf()
    workerRequests(worker, seqNr, seqNr + more)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:266
  action anyAck: bool = {
    nondet worker = state.registered.oneOf()
    nondet seqNr = 1.to(LAST_JOB).filter(n => knows(state, worker, o => o.confirmed <= n and n < o.seqNr)).oneOf()
    workerConfirms(worker, seqNr)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:368
  action anyLeaves: bool = {
    nondet worker = state.registered.oneOf()
    workerLeaves(worker)
  }

  // fraktor-added: the answer comes with any choice for what follows from it.
  action anyAnswer: bool = {
    nondet draw = Set(0, 1).oneOf()
    queueAnswers(draw)
  }

  // fraktor-added: the usual work.
  action isUsed: bool = any { anySent, anyRequest, anyAck, anyAnswer }

  // fraktor-added: both sides connect.
  action connects: bool = any { producerStarts, workerRegisters }

  // fraktor-added: less common inputs.
  action isDisturbed: bool = any { anyLeaves, answerIsLost, timePasses, any { statsAreAsked, producerStartsAgain } }

  // fraktor-added: what ends the controller, or may end it.
  action somethingEnds: bool = any { anySentUnasked, controllerIsReplaced, any { proceeds, queueStops } }

  // fraktor-added: next-state relation of the contract. The replays play it from `init`. The simulator picks a group before it
  // picks an action, so most walks reach many messages before the controller ends.
  action walk: bool = any {
    proceeds, isUsed, isUsed, connects,
    any { isDisturbed, any { timePasses, any { isUsed, any { proceeds, somethingEnds } } } },
  }

  // fraktor-added: `quint verify` starts here.
  action enterCheckpoint: bool = all {
    state.lastJob == 4, not(state.hasProducer),
    any { state' = TWO_WORKERS, state' = HANDING_OVER, state' = COMING_BACK },
  }

  // fraktor-added: the worker actions already check the sequence number. Only walks need to filter
  // the draws first to avoid wasting samples. A request may confirm zero, an acknowledgement may not.
  action workerResponds: bool = {
    nondet worker = state.registered.oneOf()
    nondet seqNr = 0.to(LAST_JOB).oneOf()
    any {
      {
        nondet more = 1.to(3).oneOf()
        workerRequests(worker, seqNr, seqNr + more)
      },
      all { seqNr > 0, workerConfirms(worker, seqNr) },
    }
  }

  // fraktor-added: every distinct action of `walk` plus the checkpoints. `somethingEnds` includes `proceeds`.
  action step: bool = any { enterCheckpoint, anySent, workerResponds, anyAnswer, connects, isDisturbed, somethingEnds }

  // fraktor-added: broken version, what a worker did not confirm is lost when it leaves.
  action mutantForgetsTheUnconfirmed: bool = {
    nondet worker = state.registered.oneOf()
    val registered = state.registered.exclude(Set(worker))
    all {
      isAtRest, knows(state, worker, o => o.unconfirmed.length() > 0),
      whenActive(state, c => eligible(c).select(other => other != worker).length() > 0),
      state' = { ...receivedNotice(quiet(state), CurrentWorkers(registered)), registered: registered, mail: [] },
    }
  }

  // fraktor-added: broken version, the queue does not learn a confirmation.
  action mutantConfirmationIsNotStored: bool = {
    nondet worker = state.registered.oneOf()
    nondet seqNr = 1.to(LAST_JOB).filter(n => knows(state, worker, o => o.confirmed < n and n < o.seqNr)).oneOf()
    val confirmed = settled(ackedByWorker(quiet(state), worker, seqNr))
    all { isAtRest, confirmed.queue != state.queue, state' = { ...confirmed, queue: state.queue } }
  }

  // fraktor-added: broken version, the producer gets its reply before the message is stored.
  action mutantRepliesBeforeTheStorage: bool = {
    nondet draw = Set(0, 1).oneOf()
    all {
      isAtRest, state.isDurable, whenActive(state, c => c.requested and eligible(c).length() > 0),
      state.lastJob < LAST_JOB,
      state' = replied(produced({ ...quiet(state), draw: draw }, true), state.lastJob + 1),
    }
  }

  // fraktor-added: broken version, a worker is chosen for a second message during the storage of the first one.
  action mutantChoosesTheWorkerTwice: bool = all {
    isAtRest, state.isDurable, state.lastJob < LAST_JOB, state.stash.length() < BUFFER,
    whenActive(state, c => c.requested and c.storing.length() > 0 and eligible(c).length() == 0),
    state' = match state.phase {
      | Active(c) => produced(active(quiet(state), { ...c, storing: [] }), false)
      | _ => state
    },
  }

  // fraktor-added: broken version, the queue keeps the message of the worker that left beside the new one.
  action mutantKeepsTheOldCopy: bool = {
    nondet draw = Set(0, 1).oneOf()
    val answered = settled(storedByQueue({ ...quiet(state), draw: draw }, true))
    all {
      isAtRest, isQueueBusy(state), answered.queue.unconfirmed.length() <= state.queue.unconfirmed.length(),
      whenActive(state, c => c.storing.indices().exists(i =>
        c.storing[i].seqNr == nextAtQueue(c) and c.storing[i].handOver != NoHandOver)),
      state' = { ...answered, queue: { ...answered.queue, unconfirmed: state.queue.unconfirmed.concat(
        answered.queue.unconfirmed.slice(answered.queue.unconfirmed.length() - 1,
          answered.queue.unconfirmed.length())) } },
    }
  }

  // fraktor-added: broken version, the producer is asked for a message while another one waits.
  action mutantAsksWhileMessagesWait: bool = {
    nondet worker = state.registered.oneOf()
    nondet seqNr = 1.to(LAST_JOB).filter(n => knows(state, worker, o => o.confirmed <= n and n < o.seqNr)).oneOf()
    nondet more = 1.to(3).oneOf()
    val asked = settled(requestedByWorker(quiet(state), worker, seqNr, seqNr + more))
    all {
      isAtRest, state.stash.length() > 0, asked.seen.requests == 0, asked.stash != state.stash,
      state' = tellRequestNext(asked),
    }
  }

  // fraktor-added: broken version, a message that nobody asked for goes to a worker.
  action mutantAcceptsAnUnaskedMessage: bool = {
    nondet ack = Set(false, true).oneOf()
    all {
      isAtRest, not(state.isDurable), state.wasAsked, state.lastJob < LAST_JOB, state.stash.length() < BUFFER,
      whenActive(state, c => not(c.requested)),
      state' = match state.phase {
        | Active(c) => settled(produced(active(quiet(state), { ...c, requested: true }), ack))
        | _ => state
      },
    }
  }

  // fraktor-added: broken version, a message that finds the stash full is dropped.
  action mutantDropsWhenFull: bool = all {
    isAtRest, not(whenActive(state, c => true)), not(hasFailed(state)), state.stash.length() == BUFFER,
    state' = quiet(state),
  }

  // fraktor-added: broken version, the controller gives up when the first attempt fails.
  action mutantGivesUpTooEarly: bool = all {
    isAtRest, whenActive(state, c => c.storing.length() > 0 and c.storing.indices().forall(i =>
      c.storing[i].attempt < ATTEMPTS)),
    state' = failed(quiet(state)),
  }

  // fraktor-added: broken version, the controller does not send what the queue gave back.
  action mutantLoadsNothing: bool = all {
    isAtRest, state.phase == Loaded, not(state.hasProducer),
    state.registered.size() > 0, state.queue.unconfirmed.length() > 0,
    state' = {
      ...settled(activatedIfReady({
        ...quiet(state), hasProducer: true, queue: { ...state.queue, unconfirmed: [] },
      })),
      queue: state.queue,
    },
  }

  // fraktor-added: walks with one broken version.
  action mutantStepForgetsTheUnconfirmed: bool = any { walk, mutantForgetsTheUnconfirmed }

  // fraktor-added: walks with one broken version.
  action mutantStepConfirmationIsNotStored: bool = any { walk, mutantConfirmationIsNotStored }

  // fraktor-added: walks with one broken version.
  action mutantStepRepliesBeforeTheStorage: bool = any { walk, mutantRepliesBeforeTheStorage }

  // fraktor-added: walks with one broken version.
  action mutantStepChoosesTheWorkerTwice: bool = any { walk, mutantChoosesTheWorkerTwice }

  // fraktor-added: walks with one broken version.
  action mutantStepKeepsTheOldCopy: bool = any { walk, mutantKeepsTheOldCopy }

  // fraktor-added: walks with one broken version.
  action mutantStepAsksWhileMessagesWait: bool = any { walk, mutantAsksWhileMessagesWait }

  // fraktor-added: walks with one broken version.
  action mutantStepAcceptsAnUnaskedMessage: bool = any { walk, mutantAcceptsAnUnaskedMessage }

  // fraktor-added: walks with one broken version.
  action mutantStepDropsWhenFull: bool = any { walk, mutantDropsWhenFull }

  // fraktor-added: walks with one broken version.
  action mutantStepGivesUpTooEarly: bool = any { walk, mutantGivesUpTooEarly }

  // fraktor-added: walks with one broken version.
  action mutantStepLoadsNothing: bool = any { walk, mutantLoadsNothing }

  // fraktor-added: the controller handles its whole mailbox.
  action settles: bool = state' = settled(state)

  // fraktor-added: the producer sends, and a worker with demand gets the message.
  action delivers(ack: bool): bool = all {
    isAtRest, whenActive(state, c => c.requested),
    state' = settled(produced(quiet(state), ack)),
  }

  // fraktor-added: the same with the storage in between.
  action storesAndDelivers(ack: bool): bool = all {
    isAtRest, state.isDurable, whenActive(state, c => c.requested),
    state' = settled(storedByQueue(quiet(settled(produced(quiet(state), ack))), true)),
  }

  // fraktor-added: the controller waits for its environment.
  val isAtRest: bool = state.mail.length() == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:78-87
  // A message stays until a worker has confirmed it. With a queue it survives the controller.
  val nothingIsLost: bool = match state.phase {
    | Active(c) => state.open.subseteq(keptJobs(state, c))
    | Failed => true
    | _ => state.open.subseteq(jobsOf(state.queue))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:99-101
  // A worker is preselected for one message at a time, and keeps its demand for that message.
  val preselectionIsSound: bool = whenActive(state, c => true) implies whenActive(state, c =>
    c.storing.indices().forall(i => and {
      1 <= c.storing[i].attempt and c.storing[i].attempt <= ATTEMPTS,
      c.storing[i].seqNr < c.currentSeqNr,
      c.storing.indices().forall(j => i == j or c.storing[i].worker != c.storing[j].worker),
      c.out.foldl(true, (ok, o) => ok and (o.worker == c.storing[i].worker implies o.hasDemand)),
    }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:85-92
  // A worker gets only what is stored for it.
  val storageComesFirst: bool = match state.phase {
    | Active(c) => state.isDurable implies c.out.foldl(true, (ok, o) =>
        o.unconfirmed.foldl(ok, (stored, u) => stored and (u.isExpired or storedFor(state.queue, o.worker, u))))
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:61-65
  // A message waits only while no worker can take it.
  val nothingWaitsInVain: bool = (isAtRest and whenActive(state, c => true)) implies
    whenActive(state, c => state.stash.length() == 0 or eligible(c).length() == 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:62
  // The producer is asked while a worker has demand. With a queue an unasked message can use the demand up.
  val demandIsPassedOn: bool = (isAtRest and not(state.isDurable) and whenActive(state, c => true)) implies
    whenActive(state, c => eligible(c).length() == 0 or c.requested)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/WorkPullingProducerController.scala:36-108
  val invariant: bool = and {
    nothingIsLost,
    preselectionIsSound,
    storageComesFirst,
    nothingWaitsInVain,
    demandIsPassedOn,
    state.stash.length() <= BUFFER,
  }
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:60-91
  run usageTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(workerRegisters).then(settles).expect(state.seen.requests == 0 and invariant)
    .then(producerSends(false, 1)).then(settles)
    .expect(state.seen.sent == [piece(2, 1, 5)] and state.seen.requests == 1 and invariant)
    .then(producerSends(false, 1)).then(settles)
    .expect(state.seen.sent == [piece(1, 1, 6)] and state.seen.requests == 0 and invariant)
    .then(workerLeaves(1)).then(settles).then(workerLeaves(2)).then(settles)
    .then(statsAreAsked).expect(state.seen.stats == [0] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:93-145
  run unconfirmedGoToTheOtherWorkerTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(false)).expect(state.seen.sent == [piece(1, 1, 5)] and state.seen.requests == 0 and invariant)
    .then(workerRequests(1, 1, 10)).then(settles).expect(state.seen.requests == 1 and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(1, 2, 6)] and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(1, 3, 7)] and state.seen.requests == 1 and invariant)
    .then(workerRegisters).then(settles).then(workerLeaves(1)).then(settles)
    .expect(state.seen.sent == [piece(2, 1, 6)] and state.stash.length() == 1 and invariant)
    .then(workerRequests(2, 1, 10)).then(settles)
    .expect(state.seen.sent == [piece(2, 2, 7)] and state.seen.requests == 0 and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(2, 3, 8)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:147-187
  run replyFollowsTheConfirmationTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(true)).expect(state.seen.sent == [piece(1, 1, 5)] and state.seen.replies == [] and invariant)
    .then(workerRequests(1, 1, 10)).then(settles).expect(state.seen.replies == [5] and invariant)
    .then(delivers(true)).expect(state.seen.replies == [] and invariant)
    .then(workerConfirms(1, 2)).then(settles).expect(state.seen.replies == [6] and invariant)
    .then(delivers(true)).then(delivers(true)).then(workerConfirms(1, 4)).then(settles)
    .expect(state.seen.replies == [7, 8] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:189-242
  run replyComesFromTheOtherWorkerTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(true)).then(workerRequests(1, 1, 10)).then(settles)
    .then(delivers(true)).then(workerConfirms(1, 2)).then(settles).expect(state.seen.replies == [6] and invariant)
    .then(delivers(true)).then(delivers(true)).then(workerRegisters).then(settles)
    .then(workerLeaves(1)).then(settles)
    .expect(state.seen.replies == [] and state.seen.sent == [piece(2, 1, 7)] and invariant)
    .then(workerRequests(2, 1, 10)).then(settles)
    .expect(state.seen.replies == [7] and state.seen.sent == [piece(2, 2, 8)] and invariant)
    .then(workerConfirms(2, 2)).then(settles).expect(state.seen.replies == [8] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/WorkPullingSpec.scala:244-283
  run newProducerIsAskedTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(false)).then(workerRequests(1, 1, 10)).then(settles).then(delivers(false))
    .then(producerStartsAgain).expect(state.seen.requests == 1 and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(1, 3, 7)] and state.seen.requests == 1 and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(1, 4, 8)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:78-117
  run unconfirmedAreLoadedTest = initWith(TwoUnconfirmed, false)
    .then(producerStarts).then(queueAnswers(0)).then(settles)
    .then(workerRegisters).then(settles)
    .expect(state.seen.commands == [StoreMessageSent(kept(5, 3, false, 1))] and state.seen.requests == 0 and invariant)
    .then(queueAnswers(0)).then(settles).expect(state.seen.sent == [piece(1, 1, 3)] and invariant)
    .expect(state.queue.unconfirmed.length() == 2 and state.queue.highestConfirmedSeqNr == 3)
    .then(workerRequests(1, 1, 10)).then(settles).then(queueAnswers(0)).then(settles)
    .expect(state.seen.sent == [piece(1, 2, 4)] and state.seen.requests == 1 and invariant)
    .then(producerSends(false, 0)).expect(state.seen.commands == [StoreMessageSent(kept(7, 5, false, 1))] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:119-160
  run replyFollowsTheStorageTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).expect(state.seen.requests == 1 and invariant)
    .then(producerSends(true, 0)).expect(state.seen.replies == [] and state.seen.sent == [] and invariant)
    .then(queueAnswers(0)).then(settles)
    .expect(state.seen.replies == [5] and state.seen.sent == [piece(1, 1, 5)] and invariant)
    .then(workerRequests(1, 1, 10)).then(settles).expect(state.seen.replies == [] and invariant)
    .then(storesAndDelivers(true)).expect(state.seen.replies == [6] and state.seen.sent == [piece(1, 2, 6)] and invariant)
    .then(workerConfirms(1, 2)).then(settles).expect(state.queue.unconfirmed == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:162-283
  run confirmationsAreStoredTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(storesAndDelivers(false))
    .expect(state.queue == { currentSeqNr: 2, highestConfirmedSeqNr: 0, unconfirmed: [kept(1, 5, false, 1)] })
    .then(workerRequests(1, 1, 5)).then(settles)
    .expect(state.queue == { currentSeqNr: 2, highestConfirmedSeqNr: 1, unconfirmed: [] } and invariant)
    .then(storesAndDelivers(true)).then(storesAndDelivers(false)).then(storesAndDelivers(true))
    .then(storesAndDelivers(false)).expect(state.seen.requests == 0 and invariant)
    .then(workerRegisters).then(settles).expect(state.seen.requests == 1 and invariant)
    .then(storesAndDelivers(false)).expect(state.seen.sent == [piece(2, 1, 10)] and invariant)
    .then(workerRequests(2, 1, 5)).then(settles)
    .expect(state.queue == {
      currentSeqNr: 7, highestConfirmedSeqNr: 6,
      unconfirmed: [kept(2, 6, true, 1), kept(3, 7, false, 1), kept(4, 8, true, 1), kept(5, 9, false, 1)],
    } and invariant)
    .then(workerConfirms(1, 3)).then(settles)
    .expect(state.queue.unconfirmed == [kept(4, 8, true, 1), kept(5, 9, false, 1)] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/delivery/DurableWorkPullingSpec.scala:285-404
  run handOverGetsANewSequenceTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(storesAndDelivers(false))
    .then(workerRequests(1, 1, 5)).then(settles)
    .then(storesAndDelivers(false)).then(storesAndDelivers(false)).then(storesAndDelivers(false))
    .then(storesAndDelivers(false)).then(workerRegisters).then(settles).then(storesAndDelivers(false))
    .then(workerRequests(2, 1, 3)).then(settles).then(workerLeaves(1)).then(settles)
    .then(queueAnswers(0)).then(settles).expect(state.seen.sent == [piece(2, 2, 6)] and invariant)
    .then(queueAnswers(0)).then(settles).expect(state.seen.sent == [piece(2, 3, 7)] and invariant)
    .expect(state.stash.length() == 2 and not(isQueueBusy(state)))
    .then(workerRequests(2, 3, 10)).then(settles).then(queueAnswers(0)).then(settles)
    .expect(state.seen.sent == [piece(2, 4, 8)] and invariant)
    .then(queueAnswers(0)).then(settles).expect(state.seen.sent == [piece(2, 5, 9)] and invariant)
    .then(workerConfirms(2, 4)).then(settles)
    .expect(state.queue == {
      currentSeqNr: 11, highestConfirmedSeqNr: 9, unconfirmed: [kept(10, 9, false, 2)],
    } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:313-314
  run unaskedMessageFailsTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(false)).then(producerSendsUnasked(false, 0)).expect(hasFailed(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:436-441
  // The request stays open until the message is stored, so a second message may come before.
  run secondMessageWaitsBeforeTheStorageTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(producerSends(false, 0))
    .then(producerSends(true, 0))
    .expect(state.stash == [Fresh({ job: 6, ack: true })] and state.seen.commands == [] and invariant)
    .then(queueAnswers(0)).then(settles).then(workerRequests(1, 1, 10)).then(settles)
    .expect(state.seen.commands == [StoreMessageSent(kept(2, 6, true, 1))] and state.seen.requests == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:322-325
  run workerLeavesDuringTheStorageTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(producerSends(true, 0))
    .then(workerLeaves(1)).then(settles).then(workerRegisters).then(settles)
    .then(queueAnswers(0)).then(settles)
    .expect(state.seen.replies == [5] and state.seen.sent == [] and invariant)
    .expect(state.seen.commands == [StoreMessageSent(kept(2, 5, false, 2))])
    .then(queueAnswers(0)).then(settles)
    .expect(state.queue == { currentSeqNr: 3, highestConfirmedSeqNr: 1, unconfirmed: [kept(2, 5, false, 2)] } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:211-224
  run loadGivesUpTest = initWith(EmptyQueue, false)
    .then(timePasses).expect(state.seen.commands == [LoadState] and invariant)
    .then(timePasses).expect(hasFailed(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:680-692
  run storeGivesUpTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(producerSends(false, 0))
    .then(answerIsLost).then(timePasses).then(settles)
    .expect(state.seen.commands == [StoreMessageSent(kept(1, 5, false, 1))] and invariant)
    .then(answerIsLost).then(timePasses).then(settles).expect(hasFailed(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:236-239
  run fullStashFailsTest = initWith(NoQueue, false)
    .then(statsAreAsked).then(statsAreAsked).expect(state.stash.length() == BUFFER and invariant)
    .then(workerRegisters).expect(hasFailed(state) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:550-551
  run stashOpensWithTheProducerTest = initWith(NoQueue, true)
    .then(statsAreAsked).then(producerStarts).then(settles)
    .expect(state.seen.stats == [1] and state.seen.requests == 1 and state.stash == [] and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:665-670
  run expiredConfirmationWaitsForTheNextRequestTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(true)).then(timePasses)
    .then(workerConfirms(1, 1)).then(settles).expect(state.seen.replies == [] and invariant)
    .then(workerRequests(1, 1, 5)).then(settles)
    .expect(state.seen.replies == [5] and state.seen.requests == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:226-227
  run queueStopsTest = initWith(EmptyQueue, true).then(producerStarts).then(queueStops).expect(hasFailed(state))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-typed/src/main/scala/org/apache/pekko/actor/typed/delivery/internal/WorkPullingProducerControllerImpl.scala:168-174
  run storedMessagesSurviveTheControllerTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(storesAndDelivers(false))
    .then(controllerIsReplaced).expect(state.seen.commands == [LoadState] and state.open == Set(5) and invariant)
    .then(producerStarts).then(queueAnswers(0)).then(settles)
    .expect(state.seen.commands == [StoreMessageSent(kept(2, 5, false, 2))] and state.seen.requests == 0 and invariant)

  // fraktor-added: the stash preserves each listing and the departed worker's pending request is obsolete.
  run stashedListingsTest = initWith(NoQueue, true).then(workerRegisters).then(workerLeaves(1))
    .then(producerStarts).expect(state.mail == [
      WorkerRequestNext({ worker: 1, confirmed: 0 }), WorkerRequestNext({ worker: 2, confirmed: 0 }),
    ])
    .then(proceeds).expect(state.seen.requests == 0 and invariant)
    .then(proceeds).expect(state.seen.requests == 1 and invariant)
    .then(delivers(false)).expect(state.seen.sent == [piece(2, 1, 5)] and invariant)

  // fraktor-added: a walk reaches `TWO_WORKERS`.
  run twoWorkersCheckpointTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(true)).then(workerRequests(1, 0, 3)).then(settles).then(delivers(false))
    .then(workerRegisters).then(settles)
    .expect(quiet(state) == TWO_WORKERS)

  // fraktor-added: a walk reaches `HANDING_OVER`.
  run handingOverCheckpointTest = initWith(EmptyQueue, true)
    .then(producerStarts).then(queueAnswers(0)).then(settles).then(storesAndDelivers(false))
    .then(workerRegisters).then(settles).then(workerLeaves(1)).then(settles)
    .expect(quiet(state) == HANDING_OVER)

  // fraktor-added: a walk reaches `COMING_BACK`.
  run comingBackCheckpointTest = initWith(NoQueue, true).then(producerStarts).then(settles)
    .then(delivers(true)).then(workerRequests(1, 0, 3)).then(settles).then(delivers(false))
    .then(workerRegisters).then(settles).then(workerLeaves(1))
    .expect(quiet(state) == COMING_BACK)

  // fraktor-added: every action from a checkpoint, by simulation.
  run stepFromCheckpointTest = init.then(enterCheckpoint).then(walk).expect(invariant)

  // fraktor-added: walks of the contract.
  run walkKeepsTheInvariantTest = init
    .then(40.reps(_ => all { assert(invariant), any { walk, controllerIsReplaced, state' = state } }))
    .expect(invariant)
}
