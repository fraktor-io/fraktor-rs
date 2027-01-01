/-
Pure specification of closed-mailbox system message routing, rejected-envelope
dead-letter routing, the run that waits in its mailbox, the messages told to a reference that names
no actor, the status word of a mailbox, and the callers inside its queue, translated from:
- `crates/actor/kernel/specs/interface/closed_mailbox_routing_contract.qnt`
- `crates/actor/kernel/specs/interface/mailbox_dead_letter_routing_contract.qnt`
- `crates/actor-typed/kernel/specs/interface/typed_event_stream_forwarder_contract.qnt`
- `crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt`
- `crates/actor/kernel/specs/interface/empty_ref_routing_contract.qnt`
- `crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt`
- `crates/actor/bundle/specs/mailbox_scheduling.qnt`
- `crates/actor/kernel/specs/interface/mailbox_type_owner_contract.qnt`

What is translated:

| Quint spec | item | here |
|---|---|---|
| `closed_mailbox_routing.qnt` | `Who` (`Child` / `DeadLetters`) | `Who` |
| `closed_mailbox_routing.qnt` | `ClosedLetterKind` | `ClosedLetterKind` |
| `closed_mailbox_routing.qnt` | `expectedLetter` | `expectedLetter` |
| `closed_mailbox_routing.qnt` | `watchClosed`, `unwatchClosed`, `stopClosed`, `resumeClosed`, `recreateClosed` | `ClosedSystemOutcome`, `routeClosedSystem` |
| `mailbox_dead_letter_routing.qnt` | `tellAccepted`, `tellOverflow`, `tellOverflowSuppressed`, `tellStopped`, `tellStoppedSuppressed` | `UserPayload`, `EnqueueOutcome`, `routeUserEnqueue` |
| `typed_event_stream_forwarder_contract.qnt` | `lettersOf` of a `DeadLetter` | `lettersAboutADeadLetter` |
| `dispatcher_direct_run_impl.qnt` | `waiting` of one mailbox | `WaitingRun` |
| `dispatcher_direct_run_impl.qnt` | `start` | `WaitingRun.start` |
| `dispatcher_direct_run_impl.qnt` | `submitted` | `WaitingRun.kept` |
| `dispatcher_direct_run_impl.qnt` | the run leaves: `ranBox`, `refusedTwice`, `died`, `closedMailbox`, `shutSystem` | `WaitingRun.emptied`, `WaitingRun.taken` |
| `empty_ref_routing.qnt` | `PAYLOADS`, `CARRIAGES`, `Sent` | `EmptyRef.Payload`, `EmptyRef.Carriage`, `EmptyRef.Sent` |
| `empty_ref_routing.qnt` | `Outcome`, `Nothing`, `Answer`, `Dead`, `Suppressed` | `EmptyRef.Outcome` and its constants |
| `empty_ref_routing.qnt` | `route` without a broken rule (`tell`, `selectNobody`) | `EmptyRef.route` |
| `empty_ref_routing.qnt` | `invariant` and its five parts | `EmptyRef.Invariant` and its five parts |
| `empty_ref_system_message_boundary.qnt` | `Party`, `Letter` | `EmptyRefSystem.Party`, `EmptyRefSystem.Letter` |
| `empty_ref_system_message_boundary.qnt` | `Kind` of what is sent | `SystemKind` |
| `empty_ref_system_message_boundary.qnt` | `State` | `EmptyRefSystem.Received` |
| `empty_ref_system_message_boundary.qnt` | `received` (`send`) | `EmptyRefSystem.received` |
| `empty_ref_system_message_boundary.qnt` | `contractHolds` (`invariant`) with `isAnswered` and its four parts | `EmptyRefSystem.ContractHolds` with `EmptyRefSystem.IsAnswered` and its four parts |
| `mailbox_scheduling.qnt` | `closed`, `scheduled`, `suspendCount` | `Status` |
| `mailbox_scheduling.qnt` | `initWith` | `Status.start` |
| `mailbox_scheduling.qnt` | `canBeScheduled` | `Status.canBeScheduled` |
| `mailbox_scheduling.qnt` | what `canInvoke` asks of the status | `Status.takesMessages` |
| `mailbox_scheduling.qnt` | `fetchedOrIn` | `Status.wins`, `StatusStep.reserve` |
| `mailbox_scheduling.qnt` | `finishIdle` | `StatusStep.goIdle` |
| `mailbox_scheduling.qnt` | `closeOutside`, `processSystem` with `Terminate` | `StatusStep.close` |
| `mailbox_scheduling.qnt` | `processSystem` with `Suspend` and `Resume`, `failInvoke` | `Status.suspended`, `Status.resumed`, `StatusStep.suspend`, `StatusStep.resume` |
| `mailbox_type_owner_contract.qnt` | `life == Closed`, `inside` | `QueueUse` |
| `mailbox_type_owner_contract.qnt` | `queue` (`aClosedActorHasNoQueue`, `aQueueInUseStays`) | `QueueUse.hasQueue` |
| `mailbox_type_owner_contract.qnt` | `entered`, `left`, `closed` | `QueueUse.entered`, `QueueUseStep.leave`, `QueueUseStep.close` |
-/

namespace MailboxRouting.Spec

/-- Party role in `closed_mailbox_routing.qnt` (`type Who = Child | DeadLetters`). -/
inductive Who where
  | child
  | deadLetters
  deriving DecidableEq, Repr

/-- Dead-letter publication shape from `closed_mailbox_routing.qnt`. -/
structure ClosedLetter where
  suppressed : Bool
  sender : Who
  recipient : Who
  deriving DecidableEq, Repr

/-- Closed-mailbox letter kinds from `closed_mailbox_routing.qnt`. -/
inductive ClosedLetterKind where
  | sentTerminate
  | sentResume
  | sentRecreate
  deriving DecidableEq, Repr

/-- `expectedLetter` from `closed_mailbox_routing.qnt`. -/
def expectedLetter (kind : ClosedLetterKind) : ClosedLetter :=
  match kind with
  | .sentTerminate => { suppressed := true, sender := .child, recipient := .deadLetters }
  | .sentResume => { suppressed := false, sender := .child, recipient := .child }
  | .sentRecreate => { suppressed := false, sender := .child, recipient := .child }

/-- Observable routing outcome for a system message sent to a closed mailbox. -/
inductive ClosedSystemOutcome where
  | notice (existenceConfirmed : Bool) (addressTerminated : Bool)
  | silent
  | letter (payload : ClosedLetter)
  deriving DecidableEq, Repr

/-- System message categories modeled in `closed_mailbox_routing.qnt` and `ClosedSystemMessageKind`. -/
inductive SystemKind where
  | create
  | suspend
  | resume
  | recreate
  | failed
  | terminate
  | supervise
  | watch
  | unwatch
  | deathWatchNotification
  deriving DecidableEq, Repr

/-- Pure closed-mailbox system message routing specification. -/
def routeClosedSystem (kind : SystemKind) (watchInvolvesDeadLetters : Bool) : ClosedSystemOutcome :=
  match kind with
  | .watch =>
    if watchInvolvesDeadLetters then .silent
    else .notice false false
  | .unwatch => .silent
  | .terminate | .deathWatchNotification =>
    .letter { suppressed := true, sender := .child, recipient := .deadLetters }
  | .create | .suspend | .resume | .recreate | .failed | .supervise =>
    .letter { suppressed := false, sender := .child, recipient := .child }

/-- User payload classification from `mailbox_dead_letter_routing.qnt`. -/
inductive UserPayload where
  | plain
  | suppressed
  deriving DecidableEq, Repr

/-- Observable enqueue outcome for a user message in `mailbox_dead_letter_routing.qnt`. -/
inductive EnqueueOutcome where
  | accepted
  | published (onSender : Bool) (suppressed : Bool)
  deriving DecidableEq, Repr

/-- Pure user-message enqueue and inline dead-letter routing specification. -/
def routeUserEnqueue (closed : Bool) (queueFull : Bool) (payload : UserPayload) : EnqueueOutcome :=
  if closed || queueFull then
    match payload with
    | .plain => .published true false
    | .suppressed => .published true true
  else
    .accepted

/-- `rejectedOnSender` + `suppressedRoutedAsSuppressedDeadLetter` + `eachTellAccountedFor`
for a single user-message enqueue decision. -/
def EnqueueInvariant (closed : Bool) (queueFull : Bool) (payload : UserPayload) (out : EnqueueOutcome) : Prop :=
  if closed || queueFull then
    out = .published true (payload == .suppressed)
  else
    out = .accepted

/-- `lettersOf` of `typed_event_stream_forwarder_contract.qnt` for a `DeadLetter`: how many dead letters
come of one that a mailbox is told. The mailbox of a stopped actor is the one of the dead letters, which
drops it (`dispatch/Mailboxes.scala:69-72`). A full mailbox makes a `DeadLetter` of whatever it refuses
(`dispatch/Mailbox.scala:436-450`), and the dead letters publish that (`actor/ActorRef.scala:705-714`). -/
def lettersAboutADeadLetter (closed : Bool) (queueFull : Bool) : Nat :=
  if closed then 0 else if queueFull then 1 else 0

/-- What `dispatcher_direct_run_impl.qnt` keeps of one mailbox: whether a run waits in it (`waiting`,
where the model writes the name of a hand-over, and `0` for none). `inTable` tells whether the actor is
in the table of its system, which is so for every actor of the model. The kernel has no name for a run,
as Pekko has none: the scheduled bit lets one run of a mailbox exist at a time (`Mailbox.scala:216-237`). -/
structure WaitingRun where
  waiting : Bool
  inTable : Bool
  deriving DecidableEq, Repr

namespace WaitingRun

/-- `start`: a new mailbox, whose actor is not in the table yet. -/
def start : WaitingRun := { waiting := false, inTable := false }

/-- The actor comes into the table. -/
def committed (m : WaitingRun) : WaitingRun := { m with inTable := true }

/-- `submitted`: the holder of the scheduled bit leaves its run in the mailbox, which then goes to the
executor (`Dispatcher.scala:146-153`). -/
def kept (m : WaitingRun) : WaitingRun := { m with waiting := true }

/-- The waiting run leaves the mailbox, whoever takes it: the thread that runs the mailbox
(`Mailbox.scala:262-272`), the box that is refused or dropped (`Dispatcher.scala:159-165`), or a
close. -/
def emptied (m : WaitingRun) : WaitingRun := { m with waiting := false }

/-- What one taker gets, and what it leaves for the next one. -/
def taken (m : WaitingRun) : Bool × WaitingRun := (m.waiting, m.emptied)

/-- A run waits only where the end of the system looks for it. -/
def Valid (m : WaitingRun) : Prop := m.waiting = true → m.inTable = true

end WaitingRun

namespace EmptyRef

/-- `PAYLOADS`: the innermost message. -/
inductive Payload where
  | plain
  | suppressed
  | suppressedDeadLetter
  | deadLetter
  | identify
  deriving DecidableEq, Repr

/-- `CARRIAGES`: whether a selection carries the message, and whether it spread. -/
inductive Carriage where
  | direct
  | selected
  | fannedOut
  deriving DecidableEq, Repr

/-- `Sent`. -/
structure Sent where
  inDeadLetter : Bool
  carriage : Carriage
  payload : Payload
  deriving DecidableEq, Repr

/-- `Outcome`: how often a message was answered and published. -/
structure Outcome where
  answers : Nat
  dead : Nat
  suppressed : Nat
  deriving DecidableEq, Repr

/-- `Nothing`. -/
def Outcome.nothing : Outcome := { answers := 0, dead := 0, suppressed := 0 }
/-- `Answer`. -/
def Outcome.answer : Outcome := { answers := 1, dead := 0, suppressed := 0 }
/-- `Dead`. -/
def Outcome.plain : Outcome := { answers := 0, dead := 1, suppressed := 0 }
/-- `Suppressed`. -/
def Outcome.quiet : Outcome := { answers := 0, dead := 0, suppressed := 1 }

/-- `route` with no broken rule. -/
def route (m : Sent) : Outcome :=
  if m.payload = .identify then
    if m.carriage = .fannedOut then .nothing else .answer
  else if m.payload = .suppressed then .quiet
  else if m.inDeadLetter = true ∧ m.carriage = .direct then .nothing
  else .plain

/-- `identifyAnswered`. -/
def IdentifyAnswered (m : Sent) (o : Outcome) : Prop :=
  m.payload = .identify → o = if m.carriage = .fannedOut then .nothing else .answer

/-- `deadLetterNotPublishedAgain`. -/
def DeadLetterNotPublishedAgain (m : Sent) (o : Outcome) : Prop :=
  m.inDeadLetter = true → m.carriage = .direct → m.payload ≠ .suppressed → m.payload ≠ .identify →
    o = .nothing

/-- `suppressedPublished`. -/
def SuppressedPublished (m : Sent) (o : Outcome) : Prop := m.payload = .suppressed → o = .quiet

/-- `othersPublished`. -/
def OthersPublished (m : Sent) (o : Outcome) : Prop :=
  m.payload ≠ .suppressed → m.payload ≠ .identify → ¬ (m.inDeadLetter = true ∧ m.carriage = .direct) →
    o = .plain

/-- `atMostOne`. -/
def AtMostOne (o : Outcome) : Prop := o.answers + o.dead + o.suppressed ≤ 1

/-- `invariant`. -/
def Invariant (m : Sent) (o : Outcome) : Prop :=
  IdentifyAnswered m o ∧ DeadLetterNotPublishedAgain m o ∧ SuppressedPublished m o ∧
    OthersPublished m o ∧ AtMostOne o

end EmptyRef

namespace EmptyRefSystem

/-- `Party` that a `Watch` or a letter names. -/
inductive Party where
  | deadLetters
  | emptyRef
  | otherRef
  deriving DecidableEq, Repr

/-- `Letter`, with its form as a flag. `NO_LETTER` is `none` of `Option Letter`. -/
structure Letter where
  suppressed : Bool
  sender : Party
  recipient : Party
  deriving DecidableEq, Repr

/-- `State`: one message and its target, the notices that its watcher got, and the letter that was published. -/
structure Received where
  target : Party
  kind : SystemKind
  watchee : Party
  watcher : Party
  notices : Nat
  letter : Option Letter
  deriving DecidableEq, Repr

/-- `suppressed`. -/
def suppressedTo (recipient : Party) : Letter := { suppressed := true, sender := .deadLetters, recipient }

/-- `answered`. -/
def answered (sent : Received) : Received :=
  if sent.watcher = .otherRef then { sent with notices := 1 }
  else { sent with letter := some (suppressedTo sent.watcher) }

/-- `received`. -/
def received (target : Party) (kind : SystemKind) (watchee watcher : Party) : Received :=
  let ignored : Received := { target, kind, watchee, watcher, notices := 0, letter := none }
  match kind with
  | .watch =>
    if watcher ≠ target ∧ (if target = .deadLetters then watchee ≠ target else watchee = target) then
      answered ignored
    else ignored
  | .terminate | .deathWatchNotification => { ignored with letter := some (suppressedTo target) }
  | _ => ignored

/-- `isAnswered`, with `emptyRefAnswers` first and `deadLettersAnswer` second. -/
def IsAnswered (r : Received) : Prop :=
  (r.target = .emptyRef ∧ r.kind = .watch ∧ r.watchee = .emptyRef ∧ r.watcher ≠ .emptyRef) ∨
    (r.target = .deadLetters ∧ r.kind = .watch ∧ r.watchee ≠ .deadLetters ∧ r.watcher ≠ .deadLetters)

instance (r : Received) : Decidable (IsAnswered r) := by unfold IsAnswered; infer_instance

/-- `onlyAnAnsweredWatchIsNoticed`. -/
def OnlyAnAnsweredWatchIsNoticed (r : Received) : Prop :=
  r.notices = if IsAnswered r ∧ r.watcher = .otherRef then 1 else 0

/-- `anAnswerToNobodyIsPublished`. -/
def AnAnswerToNobodyIsPublished (r : Received) : Prop :=
  IsAnswered r ∧ r.watcher ≠ .otherRef → r.letter = some (suppressedTo r.watcher)

/-- `suppressedMessagesNameTheTarget`. -/
def SuppressedMessagesNameTheTarget (r : Received) : Prop :=
  r.kind = .terminate ∨ r.kind = .deathWatchNotification → r.letter = some (suppressedTo r.target)

/-- `othersPublishNothing`. -/
def OthersPublishNothing (r : Received) : Prop :=
  ¬ ((r.kind = .terminate ∨ r.kind = .deathWatchNotification) ∨ (IsAnswered r ∧ r.watcher ≠ .otherRef)) →
    r.letter = none

/-- `contractHolds`. -/
def ContractHolds (r : Received) : Prop :=
  OnlyAnAnsweredWatchIsNoticed r ∧ AnAnswerToNobodyIsPublished r ∧ SuppressedMessagesNameTheTarget r ∧
    OthersPublishNothing r

instance (r : Received) : Decidable (ContractHolds r) := by
  unfold ContractHolds OnlyAnAnsweredWatchIsNoticed AnAnswerToNobodyIsPublished SuppressedMessagesNameTheTarget
    OthersPublishNothing
  infer_instance

end EmptyRefSystem

/-- What `mailbox_scheduling.qnt` keeps of one mailbox in the status word. `unused` is the bit below
the count of suspends. The model has no such bit, and no step sets it. -/
structure Status where
  closed : Bool
  scheduled : Bool
  unused : Bool
  suspends : Nat
  deriving DecidableEq, Repr

/-- One change of the status word. The kernel makes each with one atomic operation. -/
inductive StatusStep where
  | reserve
  | goIdle
  | close
  | suspend
  | resume
  deriving DecidableEq, Repr

namespace Status

/-- The highest count of suspends that the word can hold. The model has no such limit. -/
def maxSuspends : Nat := 2 ^ 29 - 1

/-- `initWith`: a new mailbox is open, idle, and not suspended. -/
def start : Status := { closed := false, scheduled := false, unused := false, suspends := 0 }

/-- `canBeScheduled`: an open mailbox runs for any message, a suspended one only for a system
message, and a closed one never. -/
def canBeScheduled (m : Status) (messages system : Bool) : Bool :=
  !m.closed && (if m.suspends = 0 then messages || system else system)

/-- What `canInvoke` asks of the status: a normal message is taken only while the mailbox is open
and not suspended. -/
def takesMessages (m : Status) : Bool := !m.closed && !m.unused && decide (m.suspends = 0)

/-- `fetchedOrIn`: the caller that turns the scheduled bit on in an open mailbox gets the run. -/
def wins (m : Status) : Bool := !m.closed && !m.scheduled

/-- One more suspend, and whether the mailbox was not suspended before. A closed mailbox refuses it,
and so does a full count. -/
def suspended (m : Status) : Option (Status × Bool) :=
  if m.closed = true ∨ m.suspends = maxSuspends then none
  else some ({ m with suspends := m.suspends + 1 }, decide (m.suspends = 0))

/-- One suspend fewer, never below zero, and whether the mailbox is not suspended any more. A closed
mailbox refuses it. -/
def resumed (m : Status) : Option (Status × Bool) :=
  if m.closed = true then none
  else some ({ m with suspends := m.suspends - 1 }, decide (m.suspends - 1 = 0))

/-- The status after one step. A suspend or a resume that is refused changes nothing. -/
def after (m : Status) : StatusStep → Status
  | .reserve => { m with scheduled := true }
  | .goIdle => { m with scheduled := false }
  | .close => { m with closed := true }
  | .suspend => (m.suspended.map Prod.fst).getD m
  | .resume => (m.resumed.map Prod.fst).getD m

end Status

/-- What `mailbox_type_owner_contract.qnt` keeps of the queue of one actor that has its queue: whether
its mailbox has closed (`life == Closed`), and who is inside the queue. The model has at most one
sender inside. Here any number of callers is. -/
structure QueueUse where
  closed : Bool
  inside : Nat
  deriving DecidableEq, Repr

/-- One change of the word that keeps count. The kernel makes each with one atomic operation. -/
inductive QueueUseStep where
  | enter
  | leave
  | close
  deriving DecidableEq, Repr

namespace QueueUse

/-- The most callers that the word can hold. The model has no such limit. -/
def maxInside : Nat := 2 ^ 31 - 1

/-- The mailbox is open, and nobody is inside its queue. -/
def start : QueueUse := { closed := false, inside := 0 }

/-- `aClosedActorHasNoQueue` and `aQueueInUseStays`: a queue is there while its mailbox is open or
somebody is inside, and it goes with the last of the two. The dead letter mailbox takes the place of
the one of a closed actor (`AbstractDispatcher.scala:279-285`), and the threads that are still inside
keep the queue from the garbage collector. -/
def hasQueue (m : QueueUse) : Bool := !m.closed || decide (m.inside ≠ 0)

/-- `entered`: one more caller. Nobody enters a queue that is gone, and a full count refuses. -/
def entered (m : QueueUse) : Option QueueUse :=
  if m.hasQueue = true ∧ m.inside < maxInside then some { m with inside := m.inside + 1 } else none

/-- The queue after one step. An entry that is refused changes nothing, and so does a leave without a
caller. -/
def after (m : QueueUse) : QueueUseStep → QueueUse
  | .enter => m.entered.getD m
  | .leave => { m with inside := m.inside - 1 }
  | .close => { m with closed := true }

end QueueUse

end MailboxRouting.Spec
