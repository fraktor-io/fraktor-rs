// spec-kind: impl
// The delivery of the calling-thread dispatcher to one actor (#259, design
// docs/design/issue-234-multithread-executor.md, section 11.15), from Pekko
// v2.0.0's testkit/CallingThreadDispatcher.scala only.
//
// Pekko runs a message for an actor on this dispatcher on the thread that
// sends it (`dispatch`, :232-246, then `runQueue`, :258-338): the sender
// enqueues and, unless the actor is suspended, processes the queue itself
// until it is empty (`process`, :279-306), system messages first (:282).
// Three cases differ:
//   - Re-entry. A send from inside the actor's own invocation, on the thread
//     that runs it, only enqueues; the invocation further up the stack drains
//     it once its handler returns (:310, `ctdLock.isHeldByCurrentThread`, and
//     the class comment, :140-161).
//   - Suspension. A send to a suspended actor only enqueues (:236-242), and
//     `resume` runs the queue on the thread that resumes (:209-221).
//   - Another thread. A sender that finds the actor running on another thread
//     waits for it and then drains (:144-150, :310-330); with nothing running
//     there, it runs the actor itself. A resume runs what was queued while
//     the actor was suspended on the resuming thread, scooping up what other
//     threads queued (:152-160).
//
// CallingThreadDispatcher uses a per-actor `ctdLock` (`CallingThreadLockDecision`,
// #1831, #2224): another thread holding the system's permit for an unrelated
// actor (`outerHolder != NONE`) never defers a send or resume for this actor.
// The sender enqueues and, unless this actor is suspended or already scheduled
// on a running thread, processes the queue synchronously on its own thread.
//
// Re-entry needs no marker of its own: the run that has the actor's cell
// holds the mailbox's scheduled bit, so a nested send cannot reserve a second
// run, and the outer run takes the message once the handler returns.
//
// Direct receive. `TestActorRef.receive` hands a message to the actor's
// instance on the caller's thread, outside the mailbox (`TestActorRef.scala:112-117`),
// and Pekko lets it overlap a run. fraktor's exclusive access to the actor does
// not, so a direct receive that finds the actor running on another thread waits
// for its `ctdLock`, as a sender does (:310-336), and handles its message once
// that run has given the cell back (#3283). A run that a thread drives by hand
// (`drive`) has the cell without the `ctdLock`; the kernel does not wait for it,
// so no direct receive waits during such a run here.
//
// A message `m` with `m >= ECHO` stands for a handler that tells its own actor
// `m + ECHO` from inside `receive`. Only messages below ECHO are sent from
// outside.
//
// The modes other than Fixed are the mistakes the design avoids. They are
// reached only through initWith in the runs below.
//   AlwaysSubmit     : every send only submits the run (the behavior before
//                      #259); a sender that could run the actor returns first.
//   NestedRun        : a re-entrant send runs the actor again inside the
//                      handler that sent it.
//   RunWhileSuspended: a send to a suspended actor runs it.
//   ResumeIdle       : resume does not run the queue (Pekko's resume does).
//   SenderEnters     : a sender on a thread that does not hold the permit
//                      enters the system while another thread holds it and
//                      fails (#1257, `sender_enters_the_system`).
// One more mistake is an action, `mutantDirectReceivePanics`: a direct receive
// that does not wait for the `ctdLock` finds the cell gone and panics (#3283).
module calling_thread_dispatch {
  type Thread = str
  type Mode = Fixed | AlwaysSubmit | NestedRun | RunWhileSuspended | ResumeIdle | SenderEnters
    | RunInsideDirect | StartBeforeHandle

  pure val THREADS: Set[Thread] = Set("T1", "T2")
  pure val NONE: Thread = "none"
  pure val ECHO: int = 10
  pure val MAX_SENDS: int = 3

  var mode: Mode
  // The thread that holds the permit for work other than this actor (a relay
  // inside its receive, or a test driving another actor), or NONE.
  var outerHolder: Thread
  // The thread whose run has the actor's cell, or NONE.
  var runner: Thread
  var scheduled: bool
  // A run handed to the executor, waiting for a thread that drives it.
  var submitted: bool
  var suspended: bool
  var queue: List[int]
  var processed: List[int]
  // The message whose send is still on its sender's stack, or -1.
  var pendingSend: int
  // Each message's send returned before the actor processed it.
  var returnedUnprocessed: Set[int]
  // Each message that returned unprocessed, together with why.
  var deferralCauses: Set[(int, str)]
  var sent: int
  var senderFailed: bool
  var processedWhileSuspended: bool
  // A send from inside a direct receive (`TestActorRef.receive`) ran the
  // actor while the direct receive had its cell out (invariant I1 of the
  // kernel's mailbox).
  var ranInsideDirect: bool
  // Whether a test actor has been spawned, and whether it started before
  // its test handle was attached.
  var spawned: bool
  var startedWithoutHandle: bool
  // The thread whose direct receive waits for the run of another thread, or
  // NONE, and the message it hands over, or -1.
  var directWaiter: Thread
  var directMessage: int
  // A direct receive panicked because another thread's run had the cell.
  var directPanicked: bool

  def canRun(t: Thread): bool = outerHolder == NONE or outerHolder == t

  // Whether `m` was sent already. Each send carries a value of its own, so a
  // value names one send (`pendingStillQueued` reads the queue by it).
  def alreadySent(m: int): bool =
    m == pendingSend or m == directMessage or queue.indices().exists(i => queue[i] == m)
      or processed.indices().exists(i => processed[i] == m)

  // Whether the handler of `m` tells its own actor from inside `receive`.
  pure def echoes(m: int): bool = m < ECHO and m % 2 == 1

  // Why a send from `t` returns before its message is processed.
  def deferralCause(t: Thread): str =
    if (suspended and mode != RunWhileSuspended) "suspended"
    else if (scheduled) "scheduled"
    else "submitted"

  action initWith(m: Mode): bool = all {
    mode' = m,
    outerHolder' = NONE,
    runner' = NONE,
    scheduled' = false,
    submitted' = false,
    suspended' = false,
    queue' = List(),
    processed' = List(),
    pendingSend' = -1,
    returnedUnprocessed' = Set(),
    deferralCauses' = Set(),
    sent' = 0,
    senderFailed' = false,
    processedWhileSuspended' = false,
    ranInsideDirect' = false,
    spawned' = false,
    startedWithoutHandle' = false,
    directWaiter' = NONE,
    directMessage' = -1,
    directPanicked' = false,
  }

  action init = initWith(Fixed)

  action unchangedRun = all {
    runner' = runner, scheduled' = scheduled, submitted' = submitted,
    queue' = queue, processed' = processed, pendingSend' = pendingSend,
  }

  action unchangedDirect = all {
    directWaiter' = directWaiter, directMessage' = directMessage, directPanicked' = directPanicked,
  }

  // Another piece of work on thread `t` takes the permit (a relay's receive).
  action holdPermit(t: Thread): bool = all {
    directWaiter != t,
    outerHolder == NONE,
    runner == NONE,
    pendingSend == -1,
    outerHolder' = t,
    mode' = mode, suspended' = suspended, returnedUnprocessed' = returnedUnprocessed,
    deferralCauses' = deferralCauses, sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    unchangedRun,
  }

  action releasePermit(t: Thread): bool = all {
    directWaiter != t,
    outerHolder == t,
    runner == NONE,
    outerHolder' = NONE,
    mode' = mode, suspended' = suspended, returnedUnprocessed' = returnedUnprocessed,
    deferralCauses' = deferralCauses, sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    unchangedRun,
  }

  // Thread `t` sends message `m` from outside the actor. A send while another
  // thread runs the actor finds the scheduled bit taken: it only enqueues,
  // and that run takes the message (Pekko's sender waits for `ctdLock` and
  // then finds the queue drained, :310-336).
  action send(t: Thread, m: int): bool = all {
    directWaiter != t,
    sent < MAX_SENDS,
    m < ECHO,
    not(alreadySent(m)),
    // A send from the thread that runs the actor comes from its handler.
    runner != t,
    sent' = sent + 1,
    mode' = mode,
    processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    outerHolder' = outerHolder,
    suspended' = suspended,
    if (mode == SenderEnters and not(canRun(t))) all {
      senderFailed' = true,
      queue' = queue, scheduled' = scheduled, submitted' = submitted, runner' = runner,
      processed' = processed, pendingSend' = pendingSend,
      returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    } else all {
      senderFailed' = senderFailed,
      queue' = queue.append(m),
      processed' = processed,
      if (mode == AlwaysSubmit or (suspended and mode != RunWhileSuspended) or scheduled) all {
        // Enqueue only. A free scheduled bit is reserved and the run submitted,
        // unless the actor is suspended (a suspended mailbox is not scheduled).
        // Per-actor `ctdLock` (#1831, #2224) runs on the sender's thread even
        // when another thread holds the system permit (`outerHolder != NONE`).
        scheduled' = (scheduled or not(suspended)),
        submitted' = (submitted or (not(scheduled) and not(suspended))),
        runner' = runner,
        // The send on the running thread's stack, if any, stays there.
        pendingSend' = pendingSend,
        returnedUnprocessed' = returnedUnprocessed.union(Set(m)),
        deferralCauses' = deferralCauses.union(Set((m, deferralCause(t)))),
      } else all {
        // The sender acquires this actor's per-actor `ctdLock` and scheduled
        // bit and runs the actor on its own thread before its send returns.
        scheduled' = true,
        submitted' = submitted,
        runner' = t,
        pendingSend' = m,
        returnedUnprocessed' = returnedUnprocessed,
        deferralCauses' = deferralCauses,
      },
    },
  }

  // A thread that can take the permit drives a submitted run.
  action drive(t: Thread): bool = all {
    directWaiter == NONE,
    submitted,
    runner == NONE,
    pendingSend == -1,
    canRun(t),
    not(suspended),
    runner' = t,
    submitted' = false,
    scheduled' = true,
    queue' = queue, processed' = processed, pendingSend' = pendingSend,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
  }

  // The run takes the next message and hands it to `receive`. A handler for
  // an echoing message tells its own actor from inside `receive`.
  action process(t: Thread): bool = all {
    runner == t,
    not(suspended) or mode == RunWhileSuspended,
    processedWhileSuspended' = (processedWhileSuspended or suspended),
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    queue.length() > 0,
    // A NestedRun send runs the actor again before the handler returns.
    processed' = if (echoes(queue.head()) and mode == NestedRun)
      processed.append(queue.head() + ECHO).append(queue.head())
    else processed.append(queue.head()),
    queue' = if (echoes(queue.head()) and mode != NestedRun) queue.tail().append(queue.head() + ECHO) else queue.tail(),
    runner' = runner, scheduled' = scheduled, submitted' = submitted, pendingSend' = pendingSend,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    sent' = sent, senderFailed' = senderFailed,
  }

  // Whether the send on the run's stack returns with its message still
  // queued: a suspend that reached the actor in the run stops it first.
  def pendingStillQueued: bool = pendingSend != -1 and queue.indices().exists(i => queue[i] == pendingSend)

  // The run ends once nothing is left or the actor is suspended, gives the
  // cell back, clears the scheduled bit, and the send on its stack returns.
  // A send that returns with its message still queued is recorded with why.
  action finishRun(t: Thread): bool = all {
    runner == t,
    queue.length() == 0 or suspended,
    runner' = NONE,
    scheduled' = false,
    submitted' = submitted,
    pendingSend' = -1,
    queue' = queue, processed' = processed,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = if (pendingStillQueued) returnedUnprocessed.union(Set(pendingSend)) else returnedUnprocessed,
    deferralCauses' = if (pendingStillQueued)
      deferralCauses.union(Set((pendingSend, if (suspended) "suspended" else "lost")))
    else deferralCauses,
    sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
  }

  // A suspend reaches the actor (from its own run, or a failure's decision).
  action suspend: bool = all {
    not(suspended),
    suspended' = true,
    mode' = mode, outerHolder' = outerHolder, returnedUnprocessed' = returnedUnprocessed,
    deferralCauses' = deferralCauses, sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    unchangedRun,
  }

  // Whether a resume runs what was queued while the actor was suspended.
  def resumeRuns: bool = mode != ResumeIdle and queue.length() > 0 and not(scheduled)

  // Thread `t` resumes the actor and, as Pekko's resume does, runs what was
  // queued while it was suspended directly on `t` under per-actor `ctdLock`
  // (`CallingThreadDispatcher.scala:152-160`, #1831, #2224).
  action resume(t: Thread): bool = all {
    directWaiter != t,
    suspended,
    runner == NONE,
    pendingSend == -1,
    suspended' = false,
    if (resumeRuns) all {
      runner' = t, scheduled' = true, submitted' = submitted,
    } else all {
      runner' = runner, scheduled' = scheduled, submitted' = submitted,
    },
    queue' = queue, processed' = processed, pendingSend' = pendingSend,
    mode' = mode, outerHolder' = outerHolder, returnedUnprocessed' = returnedUnprocessed,
    deferralCauses' = deferralCauses, sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
  }

  action idle = all {
    sent >= MAX_SENDS,
    runner == NONE,
    not(submitted),
    directWaiter == NONE,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
    unchangedRun,
  }

  // The behaviour handles `m` outside the mailbox. What it tells its own actor
  // is reserved for the next drive, as any send is, unless the actor is
  // suspended or a run is reserved already.
  action handleDirectly(m: int): bool =
    if (echoes(m) and mode == RunInsideDirect) all {
      processed' = processed.append(m).append(m + ECHO),
      queue' = queue,
      scheduled' = scheduled,
      submitted' = submitted,
      ranInsideDirect' = true,
    } else if (echoes(m)) all {
      processed' = processed.append(m),
      queue' = queue.append(m + ECHO),
      scheduled' = (scheduled or not(suspended)),
      submitted' = (submitted or (not(scheduled) and not(suspended))),
      ranInsideDirect' = ranInsideDirect,
    } else all {
      processed' = processed.append(m),
      queue' = queue,
      scheduled' = scheduled,
      submitted' = submitted,
      ranInsideDirect' = ranInsideDirect,
    }

  // `TestActorRef.receive` on thread `t`: the behaviour handles `m` at once,
  // outside the mailbox, with the actor's cell out (`TestActorRef.scala:112-117`).
  // A handler that tells its own actor queues the message, and the run waits
  // for the system's next drive, after the cell is back (#259). The broken
  // version runs the actor from inside the direct receive.
  action directReceive(t: Thread, m: int): bool = all {
    directWaiter != t,
    sent < MAX_SENDS,
    m < ECHO,
    not(alreadySent(m)),
    runner == NONE,
    pendingSend == -1,
    not(suspended),
    not(scheduled),
    canRun(t),
    sent' = sent + 1,
    handleDirectly(m),
    runner' = runner, pendingSend' = pendingSend,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedDirect,
  }

  // Whether thread `t` may ask for a direct receive of `m` that meets the run of
  // another thread: a run that a sender started, which holds the `ctdLock`.
  def meetsAnotherRun(t: Thread, m: int): bool = and {
    sent < MAX_SENDS,
    m < ECHO,
    not(alreadySent(m)),
    runner != NONE,
    runner != t,
    pendingSend != -1,
    directWaiter == NONE,
  }

  // `TestActorRef.receive` on thread `t` while another thread runs the actor:
  // the call waits for that run's `ctdLock` (`CallingThreadDispatcher.scala:310-336`, #3283).
  action requestDirectReceive(t: Thread, m: int): bool = all {
    meetsAnotherRun(t, m),
    sent' = sent + 1,
    directWaiter' = t, directMessage' = m, directPanicked' = directPanicked,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedRun,
  }

  // The run has given the cell and the `ctdLock` back: the waiting direct
  // receive of thread `t` takes both, handles its message, and returns.
  action completeDirectReceive(t: Thread): bool = all {
    directWaiter == t,
    runner == NONE,
    handleDirectly(directMessage),
    directWaiter' = NONE, directMessage' = -1, directPanicked' = directPanicked,
    runner' = runner, pendingSend' = pendingSend,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
  }

  // The broken version (#3283): the direct receive does not wait for the
  // `ctdLock`, takes the empty cell slot for re-entry, and panics.
  action mutantDirectReceivePanics(t: Thread, m: int): bool = all {
    meetsAnotherRun(t, m),
    sent' = sent + 1,
    directWaiter' = directWaiter, directMessage' = directMessage, directPanicked' = true,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect, spawned' = spawned, startedWithoutHandle' = startedWithoutHandle,
    unchangedRun,
  }

  // A test actor is spawned on thread `t`: it starts on that thread before
  // the spawn returns, once its test handle is attached, as
  // `CallingThreadDispatcher.register` runs the queue after `super.register`
  // (`CallingThreadDispatcher.scala:183-191`). The broken version starts it
  // before the handle is attached.
  action spawn(t: Thread): bool = all {
    directWaiter != t,
    not(spawned),
    canRun(t),
    runner == NONE,
    spawned' = true,
    startedWithoutHandle' = (mode == StartBeforeHandle),
    unchangedDirect,
    mode' = mode, outerHolder' = outerHolder, suspended' = suspended,
    returnedUnprocessed' = returnedUnprocessed, deferralCauses' = deferralCauses,
    sent' = sent, senderFailed' = senderFailed, processedWhileSuspended' = processedWhileSuspended,
    ranInsideDirect' = ranInsideDirect,
    unchangedRun,
  }

  action step = any {
    nondet t = oneOf(THREADS)
    nondet m = oneOf(0.to(ECHO - 1))
    any {
      holdPermit(t), releasePermit(t), send(t, m), drive(t), process(t), finishRun(t), resume(t),
      directReceive(t, m), spawn(t), requestDirectReceive(t, m), completeDirectReceive(t),
    },
    suspend,
    idle,
  }

  // The steps of the replay of a waiting direct receive. A send while another
  // thread runs the actor stays out: the kernel's sender waits for that run
  // instead of returning. The direct receive comes while the run still has a
  // message to handle, so that it meets the run in the system too.
  action directReceiveWalk(request: (Thread, int) => bool): bool = {
    nondet t = oneOf(THREADS.exclude(Set(runner)))
    nondet m = oneOf(0.to(ECHO - 1).filter(n => not(alreadySent(n))))
    nondet direct = oneOf(0.to(ECHO - 1).filter(n => not(alreadySent(n)) and not(echoes(n))))
    any {
      all { runner == NONE, directWaiter == NONE, send(t, m) },
      all { queue.length() > 0, request(t, direct) },
      all { runner != NONE, process(runner) },
      all { runner != NONE, finishRun(runner) },
      all { directWaiter != NONE, completeDirectReceive(directWaiter) },
      idle,
    }
  }
  action stepDirectReceive = directReceiveWalk((t, m) => requestDirectReceive(t, m))
  action stepMutantDirectReceivePanics = directReceiveWalk((t, m) => mutantDirectReceivePanics(t, m))

  // At most one thread runs the actor at a time (per-actor `ctdLock`).
  val runnerMayHoldPermit = runner == NONE or THREADS.contains(runner)

  // A send returns before its message is processed only when the actor is
  // suspended or a run already has the scheduled bit (re-entry or another
  // sender running this actor); never merely because another thread holds
  // the system's permit (#1831, #2224).
  val deferredOnlyWhenPermitTaken =
    deferralCauses.forall(c => c._2 == "suspended" or c._2 == "scheduled")

  // A send that runs the actor returns only after the actor has handled it,
  // or with a recorded cause: every send that returned unprocessed has one,
  // and `deferredOnlyWhenPermitTaken` limits the causes.
  val syncSendIsProcessed = returnedUnprocessed.forall(m => deferralCauses.exists(c => c._1 == m))

  // Messages are handled in the order they were queued, and a handler's own
  // send is handled after the handler that sent it.
  val echoAfterItsSender =
    processed.indices().forall(i =>
      processed[i] < ECHO or processed.indices().exists(j => j < i and processed[j] == processed[i] - ECHO))

  // A suspended actor handles nothing.
  val nothingWhileSuspended = not(processedWhileSuspended)

  // Nothing is left behind: an idle, resumed actor with messages has a run
  // reserved.
  val noStrandedMessages =
    suspended or runner != NONE or queue.length() == 0 or submitted or scheduled

  val senderNeverFails = not(senderFailed)

  // I1: no run of the actor while a direct receive has its cell out.
  val noRunInsideDirect = not(ranInsideDirect)

  // A test actor starts with its handle attached.
  val startsWithItsHandle = not(startedWithoutHandle)

  // A direct receive that meets another thread's run waits; it never panics.
  val directReceiveWaits = not(directPanicked) and ((directWaiter == NONE) iff (directMessage == -1))

  val invariant = runnerMayHoldPermit and deferredOnlyWhenPermitTaken and echoAfterItsSender
    and nothingWhileSuspended and noStrandedMessages and senderNeverFails and noRunInsideDirect
    and startsWithItsHandle and syncSendIsProcessed and directReceiveWaits

  // The test thread sends with nothing else holding the permit: it runs the
  // actor and its send returns after the actor has handled the message.
  run sendRunsOnTheSenderTest =
    init
      .then(send("T1", 2))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(2) and returnedUnprocessed == Set() and invariant)

  // Re-entry: the handler of 1 tells its own actor 11; the outer run handles
  // it after 1, and the send of 1 returns after both.
  run reentrantSendIsDeferredTest =
    init
      .then(send("T1", 1))
      .then(process("T1"))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(1, 11) and invariant)

  // Another thread sends while a relay on T1 holds the system's permit:
  // with per-actor `ctdLock` (#1831, #2224), T2 runs the actor synchronously
  // on T2 before its send returns without waiting for T1's permit.
  run sendFromAnotherThreadWhilePermitTakenTest =
    init
      .then(holdPermit("T1"))
      .then(send("T2", 2))
      .then(process("T2"))
      .then(finishRun("T2"))
      .then(releasePermit("T1"))
      .expect(processed == List(2) and returnedUnprocessed == Set() and not(senderFailed) and invariant)

  // A send to a suspended actor only enqueues; resume runs it on the
  // resuming thread.
  run suspendedSendRunsOnResumeTest =
    init
      .then(suspend)
      .then(send("T2", 2))
      .then(resume("T1"))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(2) and returnedUnprocessed == Set(2) and invariant)

  // Pekko's behavior (#1831, #2224): a send while T1 holds the system's permit
  // runs immediately on T2; then a suspend + send while suspended + resume on T2
  // drains the queued message immediately on T2 without waiting for a drive
  // (`CallingThreadDispatcher.scala:152-160`).
  run resumeAfterDeferralWaitsForADriveTest =
    init
      .then(holdPermit("T1"))
      .then(send("T2", 2))
      .then(process("T2"))
      .then(finishRun("T2"))
      .then(suspend)
      .then(send("T2", 4))
      .then(releasePermit("T1"))
      .then(resume("T2"))
      .then(process("T2"))
      .then(finishRun("T2"))
      .expect(processed == List(2, 4) and returnedUnprocessed == Set(4) and invariant)

  // A value names one send: once T1's send of 2 is handled, no thread sends
  // 2 again, so `pendingStillQueued` never takes another send's 2 for T1's.
  run aValueIsSentOnceTest =
    init
      .then(send("T1", 2))
      .then(process("T1"))
      .then(send("T2", 2))
      .fail()

  run bugAlwaysSubmitTest =
    initWith(AlwaysSubmit)
      .then(send("T1", 2))
      .expect(not(deferredOnlyWhenPermitTaken) and not(invariant))

  run bugNestedRunTest =
    initWith(NestedRun)
      .then(send("T1", 1))
      .then(process("T1"))
      .expect(not(echoAfterItsSender) and not(invariant))

  run bugRunWhileSuspendedTest =
    initWith(RunWhileSuspended)
      .then(suspend)
      .then(send("T1", 2))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(not(nothingWhileSuspended) and not(invariant))

  // Another thread sends while T1 runs the actor: the send only enqueues and
  // returns; T1's run takes the message before T1's own send returns.
  run sendWhileAnotherThreadRunsTest =
    init
      .then(send("T1", 2))
      .then(send("T2", 4))
      .expect(runner == "T1" and pendingSend == 2 and queue == List(2, 4) and invariant)
      .then(process("T1"))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(2, 4) and returnedUnprocessed == Set(4) and invariant)

  // A suspend reaches the actor inside the run a send started: the send
  // returns with its message queued, as a suspended actor's, and the resume
  // runs it.
  run syncSendStoppedBySuspendTest =
    init
      .then(send("T1", 2))
      .then(suspend)
      .then(finishRun("T1"))
      .expect(returnedUnprocessed == Set(2) and deferralCauses == Set((2, "suspended")) and invariant)
      .then(resume("T1"))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(2) and invariant)

  run bugResumeIdleTest =
    initWith(ResumeIdle)
      .then(suspend)
      .then(send("T2", 2))
      .then(resume("T1"))
      .expect(not(noStrandedMessages) and not(invariant))

  run bugSenderEntersTest =
    initWith(SenderEnters)
      .then(holdPermit("T1"))
      .then(send("T2", 2))
      .expect(not(senderNeverFails) and not(invariant))

  // A handler that tells its own actor from inside a direct receive: the
  // message waits for the system's next drive, after the cell is back.
  run directReceiveQueuesTheSelfSendTest =
    init
      .then(directReceive("T1", 1))
      .expect(processed == List(1) and queue == List(11) and submitted and invariant)
      .then(drive("T1"))
      .then(process("T1"))
      .then(finishRun("T1"))
      .expect(processed == List(1, 11) and invariant)

  // T2 asks for a direct receive while T1 runs the actor: the call waits until
  // T1's run, the handler's own send included, has given the cell back.
  run directReceiveWaitsForAnotherThreadsRunTest =
    init
      .then(send("T1", 1))
      .then(requestDirectReceive("T2", 2))
      .expect(directWaiter == "T2" and processed == List() and invariant)
      .then(process("T1"))
      .then(process("T1"))
      .expect(directWaiter == "T2" and processed == List(1, 11) and invariant)
      .then(finishRun("T1"))
      .then(completeDirectReceive("T2"))
      .expect(directWaiter == NONE and processed == List(1, 11, 2) and invariant)

  // While the run has the cell, the waiting direct receive cannot go on.
  run directReceiveDoesNotOverlapTheRunTest =
    init
      .then(send("T1", 2))
      .then(requestDirectReceive("T2", 4))
      .then(completeDirectReceive("T2"))
      .fail()

  run mutantDirectReceivePanicsTest =
    init
      .then(send("T1", 2))
      .then(mutantDirectReceivePanics("T2", 4))
      .expect(not(directReceiveWaits) and not(invariant))

  // A spawned test actor starts with its handle attached.
  run spawnStartsWithTheHandleTest =
    init
      .then(spawn("T1"))
      .expect(spawned and not(startedWithoutHandle) and invariant)

  run bugRunInsideDirectTest =
    initWith(RunInsideDirect)
      .then(directReceive("T1", 1))
      .expect(not(noRunInsideDirect) and not(invariant))

  run bugStartBeforeHandleTest =
    initWith(StartBeforeHandle)
      .then(spawn("T1"))
      .expect(not(startsWithItsHandle) and not(invariant))
}
