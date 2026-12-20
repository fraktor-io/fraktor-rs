/-
Pure specification of closed-mailbox system message routing and rejected-envelope
dead-letter routing, translated from:
- `crates/fraktor-actor/specs/closed_mailbox_routing.qnt`
- `crates/fraktor-actor/specs/mailbox_dead_letter_routing.qnt`

What is translated:

| Quint spec | item | here |
|---|---|---|
| `closed_mailbox_routing.qnt` | `Who` (`Child` / `DeadLetters`) | `Who` |
| `closed_mailbox_routing.qnt` | `ClosedLetterKind` | `ClosedLetterKind` |
| `closed_mailbox_routing.qnt` | `expectedLetter` | `expectedLetter` |
| `closed_mailbox_routing.qnt` | `watchClosed`, `unwatchClosed`, `stopClosed`, `resumeClosed`, `recreateClosed` | `ClosedSystemOutcome`, `routeClosedSystem` |
| `mailbox_dead_letter_routing.qnt` | `tellAccepted`, `tellOverflow`, `tellOverflowSuppressed`, `tellStopped`, `tellStoppedSuppressed` | `UserPayload`, `EnqueueOutcome`, `routeUserEnqueue` |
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

end MailboxRouting.Spec
