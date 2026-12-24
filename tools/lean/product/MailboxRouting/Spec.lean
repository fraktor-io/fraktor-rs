/-
Pure specification of closed-mailbox system message routing, rejected-envelope
dead-letter routing, the run that waits in its mailbox, and the messages told to a reference that
names no actor, translated from:
- `crates/actor/bundle/specs/closed_mailbox_routing.qnt`
- `crates/actor/bundle/specs/mailbox_dead_letter_routing.qnt`
- `crates/actor/bundle/specs/dispatcher_direct_run.qnt`
- `crates/actor/bundle/specs/empty_ref_routing.qnt`

What is translated:

| Quint spec | item | here |
|---|---|---|
| `closed_mailbox_routing.qnt` | `Who` (`Child` / `DeadLetters`) | `Who` |
| `closed_mailbox_routing.qnt` | `ClosedLetterKind` | `ClosedLetterKind` |
| `closed_mailbox_routing.qnt` | `expectedLetter` | `expectedLetter` |
| `closed_mailbox_routing.qnt` | `watchClosed`, `unwatchClosed`, `stopClosed`, `resumeClosed`, `recreateClosed` | `ClosedSystemOutcome`, `routeClosedSystem` |
| `mailbox_dead_letter_routing.qnt` | `tellAccepted`, `tellOverflow`, `tellOverflowSuppressed`, `tellStopped`, `tellStoppedSuppressed` | `UserPayload`, `EnqueueOutcome`, `routeUserEnqueue` |
| `dispatcher_direct_run.qnt` | `last`, `waiting`, `table` of one mailbox | `WaitingRun` |
| `dispatcher_direct_run.qnt` | `start`, `commit` | `WaitingRun.start`, `WaitingRun.committed` |
| `dispatcher_direct_run.qnt` | `kept`, the number that `enlisted` draws | `WaitingRun.kept`, `WaitingRun.drawn` |
| `dispatcher_direct_run.qnt` | the number leaves: `claims`, `submits`, `takesBack`, `closesOne`, `stops`, `moveRun` | `WaitingRun.emptied` |
| `empty_ref_routing.qnt` | `PAYLOADS`, `CARRIAGES`, `Sent` | `EmptyRef.Payload`, `EmptyRef.Carriage`, `EmptyRef.Sent` |
| `empty_ref_routing.qnt` | `Outcome`, `Nothing`, `Answer`, `Dead`, `Suppressed` | `EmptyRef.Outcome` and its constants |
| `empty_ref_routing.qnt` | `route` without a broken rule (`tell`, `selectNobody`) | `EmptyRef.route` |
| `empty_ref_routing.qnt` | `invariant` and its five parts | `EmptyRef.Invariant` and its five parts |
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

/-- What `dispatcher_direct_run.qnt` keeps of one mailbox: the last number drawn, the number of the
run that waits in the mailbox (the model writes `0` for none), and whether the actor is in the table. -/
structure WaitingRun where
  last : Nat
  waiting : Option Nat
  inTable : Bool
  deriving DecidableEq, Repr

namespace WaitingRun

/-- `start`: a new mailbox, whose actor is not in the table yet. -/
def start : WaitingRun := { last := 0, waiting := none, inTable := false }

/-- `commit`: the actor comes into the table. -/
def committed (m : WaitingRun) : WaitingRun := { m with inTable := true }

/-- The number that `enlisted` draws for a run that goes to the list. -/
def drawn (m : WaitingRun) : WaitingRun := { m with last := m.last + 1 }

/-- `kept`: the holder of the scheduled bit leaves its run in the mailbox under the next number.
It cannot while the actor is not in the table. -/
def kept (m : WaitingRun) : Option WaitingRun :=
  if m.inTable then some { m with last := m.last + 1, waiting := some (m.last + 1) } else none

/-- The waiting run leaves the mailbox, whoever takes it. -/
def emptied (m : WaitingRun) : WaitingRun := { m with waiting := none }

/-- A waiting run has the last number drawn, and its actor is in the table. -/
def Valid (m : WaitingRun) : Prop := ∀ n, m.waiting = some n → n = m.last ∧ m.inTable = true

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

end MailboxRouting.Spec
