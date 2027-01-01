// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Boundary between a failure of the user and a kernel where nobody is left to report it (#3992).
//
// The executor of a user says why it refuses a task, or why it has no thread for it. Other code of the
// user panics with a value. Pekko catches that exception, and where it logs or throws nothing, the
// garbage collector takes it. That fails nobody: the second try follows, and so does the next mailbox
// or the next task. Rust drops the failure at the place that has caught it, and the `Drop` of a user
// may panic. The kernel keeps such a panic inside and goes on with the work behind the failure.
//
// A failure is left at these places:
//
// - FailureBehindSystem: the internal tasks get a failure to log, and their system is gone
// - TaskFailureBehindSystem: the same for the failure of a task
// - InternalTicketRefused: the pool refuses the ticket of an internal task
// - InternalTicketPanics: the pool panics as it gets that ticket
// - ParkedPass: the pass over the parked tickets, where the executors of these slots refuse
// - TicketBehindEnd: a ticket is refused once the list of work has closed
// - MailboxBehindClose: a mailbox is refused once it has closed
// - RunWithoutSender: a run that no sender waits for is refused, and its system is gone
// - TicketRetry: the executor takes a ticket at the second try
// - MailboxRetry: the executor takes a mailbox at the second try
// - WaitingTaskRetry: the execution context takes a task that waited at the second try
// - TaskRetry: the dispatcher takes a task at the second try
// - TaskRefusedTwice: the caller gets the second refusal of its task, and nobody the first one
// - TerminationTaskRefused: the termination task is refused twice, and only the first refusal is logged
// - UndelayedTaskRefused: a task without a delay is refused, and the caller gets the text of it
// - KeptTicketBehindEnd: an executor keeps a ticket without a thread, and the list has closed
// - KeptMailboxBehindSystem: an executor keeps a mailbox without a thread, and its system is gone
// - LostMailbox: an executor gets no thread for a mailbox and lets go of it, and nobody else has it
// - DetourProbe: a detour asks whether an executor goes on without the system
// - RegistrationBehindSystem: the handler of refusals has lost its system
// - UnregisterBehindRegister: the interceptor of a dispatcher fails at `register`, and then at `unregister`
// - DeadlineAtEnd: an expiry fails as the system ends, and another one waits
// - GatherNotice: a watcher of a scatter-gather reply address fails at its notice, and another one waits
// - TailChopNotice: the same at the reply address of a tail-chopping router
// - DriverLog: the log fails as it hears that the thread of the scheduler has failed
// - CloseTaskWithoutLog: a task of a closing scheduler fails that has no log, and another one waits
// - CloseTaskBehindSystem: the same where the system that logs is gone
// - BoundaryClose: the boundary of the system fails as it closes, and the log gets the text of it
// - HeldMessages: the resizer of a pool fails as the pool gives back what it holds
// - CreationReplaced: the queue of an actor fails, and `Create` carries another failure
// - StopFailureReplaced: one step of the stop of an actor fails, and then a later one
// - Snapshot: an actor fails as a test reads its snapshot
// - SetState: a machine fails as a test sets its state, and the test gets the text of it
// - RestartedByPanic: an actor panics, its supervisor has logged that, and the restart has the value last
// - RestartedByError: the same for an error that the actor returns
// - RestartedBehindChild: the same for a restart that first waits for a child to stop
//
// At the last three places supervision has logged the failure already, and the actor still has it. A
// failure that a report drops is no subject here. `failure_report_drop_boundary.qnt` has those (#3960).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:55-64, actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:220-224, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171, actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala:262-272, actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:717, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:223-228, actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:307-329, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:92-119, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:247-276, actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303, actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:668, actor/src/main/scala/org/apache/pekko/actor/RepointableActorRef.scala:224-250
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatchFailureReportingSpec.scala:162-177
// Differences: a failure may panic as it is dropped, which the garbage collector never does. The places where the system is gone have no counterpart, because a Pekko dispatcher holds its event stream.
module unreported_failure_drop_rules {
  // fraktor-added: the places where nobody hears of a failure, as the head of this file lists them.
  // `ParkedPass` has the slots whose executors refuse.
  type Site =
    | FailureBehindSystem
    | TaskFailureBehindSystem
    | InternalTicketRefused
    | InternalTicketPanics
    | ParkedPass(Set[int])
    | TicketBehindEnd
    | MailboxBehindClose
    | RunWithoutSender
    | TicketRetry
    | MailboxRetry
    | WaitingTaskRetry
    | TaskRetry
    | TaskRefusedTwice
    | TerminationTaskRefused
    | UndelayedTaskRefused
    | KeptTicketBehindEnd
    | KeptMailboxBehindSystem
    | LostMailbox
    | DetourProbe
    | RegistrationBehindSystem
    | UnregisterBehindRegister
    | DeadlineAtEnd
    | GatherNotice
    | TailChopNotice
    | DriverLog
    | CloseTaskWithoutLog
    | CloseTaskBehindSystem
    | BoundaryClose
    | HeldMessages
    | CreationReplaced
    | StopFailureReplaced
    | Snapshot
    | SetState
    | RestartedByPanic
    | RestartedByError
    | RestartedBehindChild

  // fraktor-added: what leaves the place.
  type Raised = NoPanic | ByDrop

  // fraktor-added: failures that are about to come to a place. Their drops may panic.
  type Case = { site: Site, dropPanics: bool }

  // fraktor-added: what the place shows outside.
  type Contract = { site: Site, isSettled: bool, dropped: int, handedOn: int, raised: Raised }

  // fraktor-added: the slots that have a parked ticket.
  pure val SLOTS: Set[int] = Set(0, 1, 2)

  // fraktor-added: a pass fails once for each slot that refuses, and every other place once.
  pure def failuresOf(site: Site): int = match site {
    | ParkedPass(refusing) => refusing.size()
    | _ => 1
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  pure def takesAtSecondTry(site: Site): bool =
    Set(TicketRetry, MailboxRetry, WaitingTaskRetry, TaskRetry).contains(site)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:717
  pure def leavesTaskToSystem(site: Site): bool = Set(InternalTicketRefused, InternalTicketPanics).contains(site)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210
  pure def hasNextInLine(site: Site): bool = Set(
    DeadlineAtEnd,
    GatherNotice,
    TailChopNotice,
    DriverLog,
    CloseTaskWithoutLog,
    CloseTaskBehindSystem,
    HeldMessages,
  ).contains(site)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  pure def takesNextMessage(site: Site): bool =
    Set(RestartedByPanic, RestartedByError, RestartedBehindChild).contains(site)

  // fraktor-added: one piece of work waits behind the failure.
  pure def leavesWork(site: Site): bool =
    takesAtSecondTry(site) or leavesTaskToSystem(site) or hasNextInLine(site) or takesNextMessage(site)

  // fraktor-added: how much work waits behind the failures: a second try, a task that the system has
  // to hear of, the next expiry, notice, task, thread or message, or the tickets of the slots that do
  // not refuse.
  pure def workOf(site: Site): int = match site {
    | ParkedPass(refusing) => SLOTS.exclude(refusing).size()
    | _ => if (leavesWork(site)) 1 else 0
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  pure def dropPanicStaysInside(c: Contract): bool = c.raised == NoPanic

  // fraktor-added: each failure is gone once behind the place, and none is before.
  pure def everyFailureGoes(c: Contract): bool = c.dropped == (if (c.isSettled) failuresOf(c.site) else 0)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  pure def workGoesOn(c: Contract): bool = c.handedOn == (if (c.isSettled) workOf(c.site) else 0)

  // fraktor-added: all three rules together.
  pure def contractHolds(c: Contract): bool = and {
    dropPanicStaysInside(c),
    everyFailureGoes(c),
    workGoesOn(c),
  }
}

module unreported_failure_drop_boundary {
  import unreported_failure_drop_rules.*

  // fraktor-added: every place. The pass comes with each set of slots that refuse.
  pure val SITES: Set[Site] = Set(
    FailureBehindSystem,
    TaskFailureBehindSystem,
    InternalTicketRefused,
    InternalTicketPanics,
    TicketBehindEnd,
    MailboxBehindClose,
    RunWithoutSender,
    TicketRetry,
    MailboxRetry,
    WaitingTaskRetry,
    TaskRetry,
    TaskRefusedTwice,
    TerminationTaskRefused,
    UndelayedTaskRefused,
    KeptTicketBehindEnd,
    KeptMailboxBehindSystem,
    LostMailbox,
    DetourProbe,
    RegistrationBehindSystem,
    UnregisterBehindRegister,
    DeadlineAtEnd,
    GatherNotice,
    TailChopNotice,
    DriverLog,
    CloseTaskWithoutLog,
    CloseTaskBehindSystem,
    BoundaryClose,
    HeldMessages,
    CreationReplaced,
    StopFailureReplaced,
    Snapshot,
    SetState,
    RestartedByPanic,
    RestartedByError,
    RestartedBehindChild
  ).union(SLOTS.powerset().map(refusing => ParkedPass(refusing)))

  // fraktor-added: every place with failures whose drops panic or not.
  pure val CASES: Set[Case] =
    tuples(SITES, Set(false, true)).map(((site, dropPanics)) => { site: site, dropPanics: dropPanics })

  // fraktor-added: how far the place is.
  type Progress = Unstarted | Failed | Settled

  // fraktor-added: one place, and what it has shown.
  type State = {
    progress: Progress,
    site: Site,
    dropPanics: bool,
    dropped: int,
    handedOn: int,
    raised: Raised,
  }

  // fraktor-added: the single state variable.
  var state: State

  // fraktor-added: no failure yet.
  pure val initial: State = {
    progress: Unstarted,
    site: DetourProbe,
    dropPanics: false,
    dropped: 0,
    handedOn: 0,
    raised: NoPanic,
  }

  // fraktor-added: projects the state into the boundary contract.
  pure def view(s: State): Contract = {
    site: s.site,
    isSettled: s.progress == Settled,
    dropped: s.dropped,
    handedOn: s.handedOn,
    raised: s.raised,
  }

  // fraktor-added: one failure drops. Its panic leaves the place unless the drop is `isQuiet`.
  pure def withDrop(s: State, isQuiet: bool): State =
    { ...s, dropped: s.dropped + 1, raised: if (s.dropPanics and not(isQuiet)) ByDrop else s.raised }

  // fraktor-added: work goes on, unless a panic has left the place before.
  pure def withWork(s: State, count: int): State =
    if (s.raised == NoPanic) { ...s, handedOn: s.handedOn + count } else s

  // fraktor-added: the pass comes to `slot`. Its executor refuses the ticket twice or takes it.
  pure def passedSlot(s: State, slot: int, refusing: Set[int], isQuiet: bool): State =
    if (s.raised != NoPanic) s
    else if (refusing.contains(slot)) withDrop(s, isQuiet)
    else withWork(s, 1)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118
  pure def settledWith(s: State, isQuiet: bool): State = match s.site {
    | ParkedPass(refusing) => {
      val first = passedSlot(s, 0, refusing, isQuiet)
      val second = passedSlot(first, 1, refusing, isQuiet)
      passedSlot(second, 2, refusing, isQuiet)
    }
    | TaskRetry => withDrop(withWork(s, 1), isQuiet)
    | _ => withWork(withDrop(s, isQuiet), if (leavesWork(s.site)) 1 else 0)
  }

  // fraktor-added: a pass where at least one executor refuses.
  pure def parkedRefusal(site: Site): bool = match site {
    | ParkedPass(refusing) => refusing != Set()
    | _ => false
  }

  // fraktor-added: no failure yet.
  action init: bool = state' = initial

  // fraktor-added: the failures of `c` come to their place.
  action failWith(c: Case): bool = all {
    state.progress == Unstarted,
    state' = { ...initial, progress: Failed, site: c.site, dropPanics: c.dropPanics },
  }

  // fraktor-added: any of the failures.
  action failAny: bool = {
    nondet failure = CASES.oneOf()
    failWith(failure)
  }

  // fraktor-added: any of the failures whose drops panic at a place that `isAt` names.
  action failAt(isAt: Site => bool): bool = {
    nondet failure = CASES.filter(c => c.dropPanics and isAt(c.site)).oneOf()
    failWith(failure)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  action settle: bool = all {
    state.progress == Failed,
    state' = { ...settledWith(state, true), progress: Settled },
  }

  // fraktor-added: stutters behind the place.
  action rest: bool = all {
    state.progress == Settled,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { failAny, settle, rest }

  // fraktor-added: the place that `isAt` names drops its failures plainly, as all of them did
  // before #3992. The model ends where the panic leaves the place. Behind a restart the kernel let it
  // go on until it ended the process.
  action dropPlainly(isAt: Site => bool): bool = all {
    state.progress == Failed,
    state.dropPanics,
    isAt(state.site),
    state' = { ...settledWith(state, false), progress: Settled },
  }

  // fraktor-added: negative control for FailureBehindSystem, whose failure drops plainly (#3992).
  action mutantFailureBehindSystem: bool = dropPlainly(s => s == FailureBehindSystem)

  // fraktor-added: negative control for TaskFailureBehindSystem, whose failure drops plainly (#3992).
  action mutantTaskFailureBehindSystem: bool = dropPlainly(s => s == TaskFailureBehindSystem)

  // fraktor-added: negative control for InternalTicketRefused, whose failure drops plainly (#3992).
  action mutantInternalTicketRefused: bool = dropPlainly(s => s == InternalTicketRefused)

  // fraktor-added: negative control for InternalTicketPanics, whose failure drops plainly (#3992).
  action mutantInternalTicketPanics: bool = dropPlainly(s => s == InternalTicketPanics)

  // fraktor-added: negative control for ParkedPass, whose failure drops plainly (#3992).
  action mutantParkedPass: bool = dropPlainly(s => parkedRefusal(s))

  // fraktor-added: negative control for TicketBehindEnd, whose failure drops plainly (#3992).
  action mutantTicketBehindEnd: bool = dropPlainly(s => s == TicketBehindEnd)

  // fraktor-added: negative control for MailboxBehindClose, whose failure drops plainly (#3992).
  action mutantMailboxBehindClose: bool = dropPlainly(s => s == MailboxBehindClose)

  // fraktor-added: negative control for RunWithoutSender, whose failure drops plainly (#3992).
  action mutantRunWithoutSender: bool = dropPlainly(s => s == RunWithoutSender)

  // fraktor-added: negative control for TicketRetry, whose failure drops plainly (#3992).
  action mutantTicketRetry: bool = dropPlainly(s => s == TicketRetry)

  // fraktor-added: negative control for MailboxRetry, whose failure drops plainly (#3992).
  action mutantMailboxRetry: bool = dropPlainly(s => s == MailboxRetry)

  // fraktor-added: negative control for WaitingTaskRetry, whose failure drops plainly (#3992).
  action mutantWaitingTaskRetry: bool = dropPlainly(s => s == WaitingTaskRetry)

  // fraktor-added: negative control for TaskRetry, whose failure drops plainly (#3992).
  action mutantTaskRetry: bool = dropPlainly(s => s == TaskRetry)

  // fraktor-added: negative control for TaskRefusedTwice, whose failure drops plainly (#3992).
  action mutantTaskRefusedTwice: bool = dropPlainly(s => s == TaskRefusedTwice)

  // fraktor-added: negative control for TerminationTaskRefused, whose failure drops plainly (#3992).
  action mutantTerminationTaskRefused: bool = dropPlainly(s => s == TerminationTaskRefused)

  // fraktor-added: negative control for UndelayedTaskRefused, whose failure drops plainly (#3992).
  action mutantUndelayedTaskRefused: bool = dropPlainly(s => s == UndelayedTaskRefused)

  // fraktor-added: negative control for KeptTicketBehindEnd, whose failure drops plainly (#3992).
  action mutantKeptTicketBehindEnd: bool = dropPlainly(s => s == KeptTicketBehindEnd)

  // fraktor-added: negative control for KeptMailboxBehindSystem, whose failure drops plainly (#3992).
  action mutantKeptMailboxBehindSystem: bool = dropPlainly(s => s == KeptMailboxBehindSystem)

  // fraktor-added: negative control for LostMailbox, whose failure drops plainly (#3992).
  action mutantLostMailbox: bool = dropPlainly(s => s == LostMailbox)

  // fraktor-added: negative control for DetourProbe, whose failure drops plainly (#3992).
  action mutantDetourProbe: bool = dropPlainly(s => s == DetourProbe)

  // fraktor-added: negative control for RegistrationBehindSystem, whose failure drops plainly (#3992).
  action mutantRegistrationBehindSystem: bool = dropPlainly(s => s == RegistrationBehindSystem)

  // fraktor-added: negative control for UnregisterBehindRegister, whose failure drops plainly (#3992).
  action mutantUnregisterBehindRegister: bool = dropPlainly(s => s == UnregisterBehindRegister)

  // fraktor-added: negative control for DeadlineAtEnd, whose failure drops plainly (#3992).
  action mutantDeadlineAtEnd: bool = dropPlainly(s => s == DeadlineAtEnd)

  // fraktor-added: negative control for GatherNotice, whose failure drops plainly (#3992).
  action mutantGatherNotice: bool = dropPlainly(s => s == GatherNotice)

  // fraktor-added: negative control for TailChopNotice, whose failure drops plainly (#3992).
  action mutantTailChopNotice: bool = dropPlainly(s => s == TailChopNotice)

  // fraktor-added: negative control for DriverLog, whose failure drops plainly (#3992).
  action mutantDriverLog: bool = dropPlainly(s => s == DriverLog)

  // fraktor-added: negative control for CloseTaskWithoutLog, whose failure drops plainly (#3992).
  action mutantCloseTaskWithoutLog: bool = dropPlainly(s => s == CloseTaskWithoutLog)

  // fraktor-added: negative control for CloseTaskBehindSystem, whose failure drops plainly (#3992).
  action mutantCloseTaskBehindSystem: bool = dropPlainly(s => s == CloseTaskBehindSystem)

  // fraktor-added: negative control for BoundaryClose, whose failure drops plainly (#3992).
  action mutantBoundaryClose: bool = dropPlainly(s => s == BoundaryClose)

  // fraktor-added: negative control for HeldMessages, whose failure drops plainly (#3992).
  action mutantHeldMessages: bool = dropPlainly(s => s == HeldMessages)

  // fraktor-added: negative control for CreationReplaced, whose failure drops plainly (#3992).
  action mutantCreationReplaced: bool = dropPlainly(s => s == CreationReplaced)

  // fraktor-added: negative control for StopFailureReplaced, whose failure drops plainly (#3992).
  action mutantStopFailureReplaced: bool = dropPlainly(s => s == StopFailureReplaced)

  // fraktor-added: negative control for Snapshot, whose failure drops plainly (#3992).
  action mutantSnapshot: bool = dropPlainly(s => s == Snapshot)

  // fraktor-added: negative control for SetState, whose failure drops plainly (#3992).
  action mutantSetState: bool = dropPlainly(s => s == SetState)

  // fraktor-added: negative control for RestartedByPanic, whose failure drops plainly (#3992).
  action mutantRestartedByPanic: bool = dropPlainly(s => s == RestartedByPanic)

  // fraktor-added: negative control for RestartedByError, whose failure drops plainly (#3992).
  action mutantRestartedByError: bool = dropPlainly(s => s == RestartedByError)

  // fraktor-added: negative control for RestartedBehindChild, whose failure drops plainly (#3992).
  action mutantRestartedBehindChild: bool = dropPlainly(s => s == RestartedBehindChild)

  // fraktor-added: walks that may take `mutantFailureBehindSystem`.
  action mutantStepFailureBehindSystem: bool = any { failAt(s => s == FailureBehindSystem), settle, rest, mutantFailureBehindSystem }

  // fraktor-added: walks that may take `mutantTaskFailureBehindSystem`.
  action mutantStepTaskFailureBehindSystem: bool = any { failAt(s => s == TaskFailureBehindSystem), settle, rest, mutantTaskFailureBehindSystem }

  // fraktor-added: walks that may take `mutantInternalTicketRefused`.
  action mutantStepInternalTicketRefused: bool = any { failAt(s => s == InternalTicketRefused), settle, rest, mutantInternalTicketRefused }

  // fraktor-added: walks that may take `mutantInternalTicketPanics`.
  action mutantStepInternalTicketPanics: bool = any { failAt(s => s == InternalTicketPanics), settle, rest, mutantInternalTicketPanics }

  // fraktor-added: walks that may take `mutantParkedPass`.
  action mutantStepParkedPass: bool = any { failAt(s => parkedRefusal(s)), settle, rest, mutantParkedPass }

  // fraktor-added: walks that may take `mutantTicketBehindEnd`.
  action mutantStepTicketBehindEnd: bool = any { failAt(s => s == TicketBehindEnd), settle, rest, mutantTicketBehindEnd }

  // fraktor-added: walks that may take `mutantMailboxBehindClose`.
  action mutantStepMailboxBehindClose: bool = any { failAt(s => s == MailboxBehindClose), settle, rest, mutantMailboxBehindClose }

  // fraktor-added: walks that may take `mutantRunWithoutSender`.
  action mutantStepRunWithoutSender: bool = any { failAt(s => s == RunWithoutSender), settle, rest, mutantRunWithoutSender }

  // fraktor-added: walks that may take `mutantTicketRetry`.
  action mutantStepTicketRetry: bool = any { failAt(s => s == TicketRetry), settle, rest, mutantTicketRetry }

  // fraktor-added: walks that may take `mutantMailboxRetry`.
  action mutantStepMailboxRetry: bool = any { failAt(s => s == MailboxRetry), settle, rest, mutantMailboxRetry }

  // fraktor-added: walks that may take `mutantWaitingTaskRetry`.
  action mutantStepWaitingTaskRetry: bool = any { failAt(s => s == WaitingTaskRetry), settle, rest, mutantWaitingTaskRetry }

  // fraktor-added: walks that may take `mutantTaskRetry`.
  action mutantStepTaskRetry: bool = any { failAt(s => s == TaskRetry), settle, rest, mutantTaskRetry }

  // fraktor-added: walks that may take `mutantTaskRefusedTwice`.
  action mutantStepTaskRefusedTwice: bool = any { failAt(s => s == TaskRefusedTwice), settle, rest, mutantTaskRefusedTwice }

  // fraktor-added: walks that may take `mutantTerminationTaskRefused`.
  action mutantStepTerminationTaskRefused: bool = any { failAt(s => s == TerminationTaskRefused), settle, rest, mutantTerminationTaskRefused }

  // fraktor-added: walks that may take `mutantUndelayedTaskRefused`.
  action mutantStepUndelayedTaskRefused: bool = any { failAt(s => s == UndelayedTaskRefused), settle, rest, mutantUndelayedTaskRefused }

  // fraktor-added: walks that may take `mutantKeptTicketBehindEnd`.
  action mutantStepKeptTicketBehindEnd: bool = any { failAt(s => s == KeptTicketBehindEnd), settle, rest, mutantKeptTicketBehindEnd }

  // fraktor-added: walks that may take `mutantKeptMailboxBehindSystem`.
  action mutantStepKeptMailboxBehindSystem: bool = any { failAt(s => s == KeptMailboxBehindSystem), settle, rest, mutantKeptMailboxBehindSystem }

  // fraktor-added: walks that may take `mutantLostMailbox`.
  action mutantStepLostMailbox: bool = any { failAt(s => s == LostMailbox), settle, rest, mutantLostMailbox }

  // fraktor-added: walks that may take `mutantDetourProbe`.
  action mutantStepDetourProbe: bool = any { failAt(s => s == DetourProbe), settle, rest, mutantDetourProbe }

  // fraktor-added: walks that may take `mutantRegistrationBehindSystem`.
  action mutantStepRegistrationBehindSystem: bool = any { failAt(s => s == RegistrationBehindSystem), settle, rest, mutantRegistrationBehindSystem }

  // fraktor-added: walks that may take `mutantUnregisterBehindRegister`.
  action mutantStepUnregisterBehindRegister: bool = any { failAt(s => s == UnregisterBehindRegister), settle, rest, mutantUnregisterBehindRegister }

  // fraktor-added: walks that may take `mutantDeadlineAtEnd`.
  action mutantStepDeadlineAtEnd: bool = any { failAt(s => s == DeadlineAtEnd), settle, rest, mutantDeadlineAtEnd }

  // fraktor-added: walks that may take `mutantGatherNotice`.
  action mutantStepGatherNotice: bool = any { failAt(s => s == GatherNotice), settle, rest, mutantGatherNotice }

  // fraktor-added: walks that may take `mutantTailChopNotice`.
  action mutantStepTailChopNotice: bool = any { failAt(s => s == TailChopNotice), settle, rest, mutantTailChopNotice }

  // fraktor-added: walks that may take `mutantDriverLog`.
  action mutantStepDriverLog: bool = any { failAt(s => s == DriverLog), settle, rest, mutantDriverLog }

  // fraktor-added: walks that may take `mutantCloseTaskWithoutLog`.
  action mutantStepCloseTaskWithoutLog: bool = any { failAt(s => s == CloseTaskWithoutLog), settle, rest, mutantCloseTaskWithoutLog }

  // fraktor-added: walks that may take `mutantCloseTaskBehindSystem`.
  action mutantStepCloseTaskBehindSystem: bool = any { failAt(s => s == CloseTaskBehindSystem), settle, rest, mutantCloseTaskBehindSystem }

  // fraktor-added: walks that may take `mutantBoundaryClose`.
  action mutantStepBoundaryClose: bool = any { failAt(s => s == BoundaryClose), settle, rest, mutantBoundaryClose }

  // fraktor-added: walks that may take `mutantHeldMessages`.
  action mutantStepHeldMessages: bool = any { failAt(s => s == HeldMessages), settle, rest, mutantHeldMessages }

  // fraktor-added: walks that may take `mutantCreationReplaced`.
  action mutantStepCreationReplaced: bool = any { failAt(s => s == CreationReplaced), settle, rest, mutantCreationReplaced }

  // fraktor-added: walks that may take `mutantStopFailureReplaced`.
  action mutantStepStopFailureReplaced: bool = any { failAt(s => s == StopFailureReplaced), settle, rest, mutantStopFailureReplaced }

  // fraktor-added: walks that may take `mutantSnapshot`.
  action mutantStepSnapshot: bool = any { failAt(s => s == Snapshot), settle, rest, mutantSnapshot }

  // fraktor-added: walks that may take `mutantSetState`.
  action mutantStepSetState: bool = any { failAt(s => s == SetState), settle, rest, mutantSetState }

  // fraktor-added: walks that may take `mutantRestartedByPanic`.
  action mutantStepRestartedByPanic: bool = any { failAt(s => s == RestartedByPanic), settle, rest, mutantRestartedByPanic }

  // fraktor-added: walks that may take `mutantRestartedByError`.
  action mutantStepRestartedByError: bool = any { failAt(s => s == RestartedByError), settle, rest, mutantRestartedByError }

  // fraktor-added: walks that may take `mutantRestartedBehindChild`.
  action mutantStepRestartedBehindChild: bool = any { failAt(s => s == RestartedBehindChild), settle, rest, mutantRestartedBehindChild }

  // fraktor-added: all rules of the contract hold in every reachable state.
  val contractKept: bool = contractHolds(view(state))

  // fraktor-added: invariant checked by `quint verify`.
  val invariant: bool = contractKept

  // fraktor-added: the log is gone, and the failure goes alone.
  run failureBehindSystemGoesTest = init
    .then(failWith({ site: FailureBehindSystem, dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 1 and state.handedOn == 0 and invariant)

  // fraktor-added: the slots that do not refuse get their tickets, before and behind the one that does.
  run passGoesOnBehindRefusalTest = init
    .then(failWith({ site: ParkedPass(Set(1)), dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 1 and state.handedOn == 2 and invariant)

  // fraktor-added: every slot refuses, and each failure goes.
  run passWhereAllRefuseTest = init
    .then(failWith({ site: ParkedPass(SLOTS), dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 3 and state.handedOn == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:146-171
  run secondTryFollowsRefusalTest = init
    .then(failWith({ site: MailboxRetry, dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 1 and state.handedOn == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/LightArrayRevolverScheduler.scala:188-210
  run nextTaskFollowsFailedOneTest = init
    .then(failWith({ site: CloseTaskBehindSystem, dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 1 and state.handedOn == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/dungeon/FaultHandling.scala:278-303
  run nextMessageFollowsRestartTest = init
    .then(failWith({ site: RestartedByPanic, dropPanics: true }))
    .then(settle)
    .expect(state.raised == NoPanic and state.dropped == 1 and state.handedOn == 1 and invariant)

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantFailureBehindSystemTest = init
    .then(failWith({ site: FailureBehindSystem, dropPanics: true }))
    .then(mutantFailureBehindSystem)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantTaskFailureBehindSystemTest = init
    .then(failWith({ site: TaskFailureBehindSystem, dropPanics: true }))
    .then(mutantTaskFailureBehindSystem)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantInternalTicketRefusedTest = init
    .then(failWith({ site: InternalTicketRefused, dropPanics: true }))
    .then(mutantInternalTicketRefused)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantInternalTicketPanicsTest = init
    .then(failWith({ site: InternalTicketPanics, dropPanics: true }))
    .then(mutantInternalTicketPanics)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`, and keeps a failure.
  run mutantParkedPassTest = init
    .then(failWith({ site: ParkedPass(Set(0, 1)), dropPanics: true }))
    .then(mutantParkedPass)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))) and not(everyFailureGoes(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantTicketBehindEndTest = init
    .then(failWith({ site: TicketBehindEnd, dropPanics: true }))
    .then(mutantTicketBehindEnd)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantMailboxBehindCloseTest = init
    .then(failWith({ site: MailboxBehindClose, dropPanics: true }))
    .then(mutantMailboxBehindClose)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantRunWithoutSenderTest = init
    .then(failWith({ site: RunWithoutSender, dropPanics: true }))
    .then(mutantRunWithoutSender)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantTicketRetryTest = init
    .then(failWith({ site: TicketRetry, dropPanics: true }))
    .then(mutantTicketRetry)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantMailboxRetryTest = init
    .then(failWith({ site: MailboxRetry, dropPanics: true }))
    .then(mutantMailboxRetry)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantWaitingTaskRetryTest = init
    .then(failWith({ site: WaitingTaskRetry, dropPanics: true }))
    .then(mutantWaitingTaskRetry)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantTaskRetryTest = init
    .then(failWith({ site: TaskRetry, dropPanics: true }))
    .then(mutantTaskRetry)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantTaskRefusedTwiceTest = init
    .then(failWith({ site: TaskRefusedTwice, dropPanics: true }))
    .then(mutantTaskRefusedTwice)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantTerminationTaskRefusedTest = init
    .then(failWith({ site: TerminationTaskRefused, dropPanics: true }))
    .then(mutantTerminationTaskRefused)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantUndelayedTaskRefusedTest = init
    .then(failWith({ site: UndelayedTaskRefused, dropPanics: true }))
    .then(mutantUndelayedTaskRefused)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantKeptTicketBehindEndTest = init
    .then(failWith({ site: KeptTicketBehindEnd, dropPanics: true }))
    .then(mutantKeptTicketBehindEnd)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantKeptMailboxBehindSystemTest = init
    .then(failWith({ site: KeptMailboxBehindSystem, dropPanics: true }))
    .then(mutantKeptMailboxBehindSystem)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantLostMailboxTest = init
    .then(failWith({ site: LostMailbox, dropPanics: true }))
    .then(mutantLostMailbox)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantDetourProbeTest = init
    .then(failWith({ site: DetourProbe, dropPanics: true }))
    .then(mutantDetourProbe)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantRegistrationBehindSystemTest = init
    .then(failWith({ site: RegistrationBehindSystem, dropPanics: true }))
    .then(mutantRegistrationBehindSystem)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantUnregisterBehindRegisterTest = init
    .then(failWith({ site: UnregisterBehindRegister, dropPanics: true }))
    .then(mutantUnregisterBehindRegister)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantDeadlineAtEndTest = init
    .then(failWith({ site: DeadlineAtEnd, dropPanics: true }))
    .then(mutantDeadlineAtEnd)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantGatherNoticeTest = init
    .then(failWith({ site: GatherNotice, dropPanics: true }))
    .then(mutantGatherNotice)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantTailChopNoticeTest = init
    .then(failWith({ site: TailChopNotice, dropPanics: true }))
    .then(mutantTailChopNotice)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantDriverLogTest = init
    .then(failWith({ site: DriverLog, dropPanics: true }))
    .then(mutantDriverLog)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantCloseTaskWithoutLogTest = init
    .then(failWith({ site: CloseTaskWithoutLog, dropPanics: true }))
    .then(mutantCloseTaskWithoutLog)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantCloseTaskBehindSystemTest = init
    .then(failWith({ site: CloseTaskBehindSystem, dropPanics: true }))
    .then(mutantCloseTaskBehindSystem)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantBoundaryCloseTest = init
    .then(failWith({ site: BoundaryClose, dropPanics: true }))
    .then(mutantBoundaryClose)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantHeldMessagesTest = init
    .then(failWith({ site: HeldMessages, dropPanics: true }))
    .then(mutantHeldMessages)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantCreationReplacedTest = init
    .then(failWith({ site: CreationReplaced, dropPanics: true }))
    .then(mutantCreationReplaced)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantStopFailureReplacedTest = init
    .then(failWith({ site: StopFailureReplaced, dropPanics: true }))
    .then(mutantStopFailureReplaced)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantSnapshotTest = init
    .then(failWith({ site: Snapshot, dropPanics: true }))
    .then(mutantSnapshot)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` alone.
  run mutantSetStateTest = init
    .then(failWith({ site: SetState, dropPanics: true }))
    .then(mutantSetState)
    .expect(not(dropPanicStaysInside(view(state))) and workGoesOn(view(state)))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantRestartedByPanicTest = init
    .then(failWith({ site: RestartedByPanic, dropPanics: true }))
    .then(mutantRestartedByPanic)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantRestartedByErrorTest = init
    .then(failWith({ site: RestartedByError, dropPanics: true }))
    .then(mutantRestartedByError)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))

  // fraktor-added: negative control breaks `dropPanicStaysInside` and `workGoesOn`.
  run mutantRestartedBehindChildTest = init
    .then(failWith({ site: RestartedBehindChild, dropPanics: true }))
    .then(mutantRestartedBehindChild)
    .expect(not(dropPanicStaysInside(view(state))) and not(workGoesOn(view(state))))
    .expect(not(invariant))
}
