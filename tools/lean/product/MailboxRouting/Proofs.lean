/-
Proofs about `ClosedSystemMessageRoute`, `RejectedEnvelopeRoute`, and `MailboxStatusWord`
(`crates/actor/domain/src/dispatch/mailbox/`, Issue #57), against the Spec
translated from `crates/actor/kernel/specs/interface/closed_mailbox_routing_contract.qnt` and
`crates/actor/kernel/specs/interface/mailbox_dead_letter_routing_contract.qnt`. `WaitingRun.lean` has the proofs
about `WaitingRunWord`, and `StatusWord.lean` the refinement of every query and step of
`MailboxStatusWord`:

| Quint spec | item | theorem |
|---|---|---|
| `closed_mailbox_routing.qnt` | `closedWatchAnswered` | `closed_watch_answered` |
| `closed_mailbox_routing.qnt` | `lettersMatchSent` | `letters_match_sent` |
| `closed_mailbox_routing.qnt` | `invariant` | `closed_routing_invariant` |
| `closed_mailbox_routing.qnt` | `expectedLetter` | `expected_letter_refines` |
| `closed_mailbox_routing.qnt` | `watchClosed` | `watch_closed_refines` |
| `closed_mailbox_routing.qnt` | `unwatchClosed` | `unwatch_closed_refines` |
| `closed_mailbox_routing.qnt` | `stopClosed` | `stop_closed_refines` |
| `closed_mailbox_routing.qnt` | `resumeClosed` | `resume_closed_refines` |
| `closed_mailbox_routing.qnt` | `recreateClosed` | `recreate_closed_refines` |
| `mailbox_dead_letter_routing.qnt` | `rejectedOnSender` | `rejected_on_sender` |
| `mailbox_dead_letter_routing.qnt` | `suppressedRoutedAsSuppressedDeadLetter` | `suppressed_routed_as_suppressed_dead_letter` |
| `mailbox_dead_letter_routing.qnt` | `eachTellAccountedFor` | `each_tell_accounted_for` |
| `mailbox_dead_letter_routing.qnt` | `invariant` | `mailbox_dead_letter_invariant` |
| `mailbox_dead_letter_routing.qnt` | `tellAccepted` | `tell_accepted_refines` |
| `mailbox_dead_letter_routing.qnt` | `tellOverflow` | `tell_overflow_refines` |
| `mailbox_dead_letter_routing.qnt` | `tellOverflowSuppressed` | `tell_overflow_suppressed_refines` |
| `mailbox_dead_letter_routing.qnt` | `tellStopped` | `tell_stopped_refines` |
| `mailbox_dead_letter_routing.qnt` | `tellStoppedSuppressed` | `tell_stopped_suppressed_refines` |
| `MailboxStatusWord` | bit transitions | `status_closed_never_can_be_scheduled`, `status_suspended_requires_system_messages`, `status_open_unsuspended_can_be_scheduled`, `status_closed_refuses_suspend`, `status_closed_refuses_resume`, `status_new_is_open` |
-/
import RestartHistory.Funs
import MailboxRouting.Spec

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain
open MailboxRouting.Spec

abbrev RustSystemKind := dispatch.mailbox.closed_system_message_kind.ClosedSystemMessageKind
abbrev RustSystemRoute := dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute
abbrev RustPayloadClass := dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass
abbrev RustEnvelopeRoute := dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute
abbrev RustStatusWord := dispatch.mailbox.mailbox_status_word.MailboxStatusWord

/-- Abstraction from Rust `ClosedSystemMessageKind` to `Spec.SystemKind`. -/
def absSystemKind : RustSystemKind → SystemKind
  | .Create => .create
  | .Suspend => .suspend
  | .Resume => .resume
  | .Recreate => .recreate
  | .Failed => .failed
  | .Terminate => .terminate
  | .Supervise => .supervise
  | .Watch => .watch
  | .Unwatch => .unwatch
  | .DeathWatchNotification => .deathWatchNotification

/-- Embedding of `Spec.ClosedLetterKind` into Rust `ClosedSystemMessageKind`. -/
def toRustLetterKind : ClosedLetterKind → RustSystemKind
  | .sentTerminate => .Terminate
  | .sentResume => .Resume
  | .sentRecreate => .Recreate

/-- Abstraction from Rust `ClosedSystemMessageRoute` to `Spec.ClosedSystemOutcome`. -/
def absSystemRoute : RustSystemRoute → ClosedSystemOutcome
  | .ReplyDeathWatchNotification ec at_ => .notice ec at_
  | .Ignore => .silent
  | .PublishSuppressedDeadLetter =>
    .letter { suppressed := true, sender := .child, recipient := .deadLetters }
  | .PublishPlainDeadLetter =>
    .letter { suppressed := false, sender := .child, recipient := .child }

/-- Embedding of `Spec.UserPayload` into Rust `EnvelopePayloadClass`. -/
def toRustUserPayload : UserPayload → RustPayloadClass
  | .plain => .Plain
  | .suppressed => .Suppressed

/-- Abstraction from an optional `RejectedEnvelopeRoute` (user enqueue result) to `Spec.EnqueueOutcome`. -/
def absUserEnqueue : Option RustEnvelopeRoute → Option EnqueueOutcome
  | none => some .accepted
  | some .PublishPlainDeadLetter => some (.published true false)
  | some .PublishSuppressedDeadLetter => some (.published true true)
  | some .Drop => none
  | some .WrapInPlainDeadLetter => none
  | some .ReplyEmptyIdentity => none

/-! ## Closed-mailbox system message routing (`closed_mailbox_routing.qnt`) -/

/- Informal: case split on all 10 `ClosedSystemMessageKind` variants and the
`watchInvolvesDeadLetters` flag; each matches `Spec.routeClosedSystem`. -/
theorem closed_routing_invariant (kind : RustSystemKind) (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide kind watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = routeClosedSystem (absSystemKind kind) watchInvolvesDeadLetters := by
  cases kind <;> cases watchInvolvesDeadLetters <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Watch` on a closed mailbox (not involving `deadLetters`) always
answers with `DeathWatchNotification(watchee, false, false)`. -/
theorem closed_watch_answered :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Watch false = ok route ∧
      absSystemRoute route = .notice false false := by
  exact ⟨.ReplyDeathWatchNotification false false, rfl, rfl⟩

/- Informal: `Watch` on a closed mailbox refines `routeClosedSystem .watch`. -/
theorem watch_closed_refines (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Watch watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = routeClosedSystem .watch watchInvolvesDeadLetters := by
  cases watchInvolvesDeadLetters <;> exact ⟨_, rfl, rfl⟩

/- Informal: `Unwatch` on a closed mailbox is always ignored silently. -/
theorem unwatch_closed_refines (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Unwatch watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = .silent := by
  exact ⟨.Ignore, rfl, rfl⟩

/- Informal: `Terminate` on a closed mailbox always publishes `SuppressedDeadLetter`. -/
theorem stop_closed_refines (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Terminate watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = .letter (expectedLetter .sentTerminate) := by
  exact ⟨.PublishSuppressedDeadLetter, rfl, rfl⟩

/- Informal: `Resume` on a closed mailbox always publishes plain `DeadLetter`. -/
theorem resume_closed_refines (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Resume watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = .letter (expectedLetter .sentResume) := by
  exact ⟨.PublishPlainDeadLetter, rfl, rfl⟩

/- Informal: `Recreate` on a closed mailbox always publishes plain `DeadLetter`. -/
theorem recreate_closed_refines (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide .Recreate watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = .letter (expectedLetter .sentRecreate) := by
  exact ⟨.PublishPlainDeadLetter, rfl, rfl⟩

/- Informal: case split on `ClosedLetterKind`; every closed-mailbox letter kind
maps to `expectedLetter kind`. -/
theorem letters_match_sent (kind : ClosedLetterKind) (watchInvolvesDeadLetters : Bool) :
    ∃ route,
      dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.decide (toRustLetterKind kind) watchInvolvesDeadLetters = ok route ∧
      absSystemRoute route = .letter (expectedLetter kind) := by
  cases kind <;> exact ⟨_, rfl, rfl⟩

/- Informal: `is_suppressed_system_dead_letter` agrees with `(expectedLetter kind).suppressed`. -/
theorem expected_letter_refines (kind : ClosedLetterKind) :
    dispatch.mailbox.closed_system_message_route.ClosedSystemMessageRoute.is_suppressed_system_dead_letter
      (toRustLetterKind kind) = ok (expectedLetter kind).suppressed := by
  cases kind <;> rfl

/-! ## Rejected user-envelope routing (`mailbox_dead_letter_routing.qnt`) -/

/- Informal: open mailbox with room accepts every user payload without routing to dead letters. -/
theorem tell_accepted_refines (status : RustStatusWord) (payload : UserPayload)
    (hopen : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok false) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status false (toRustUserPayload payload) = ok none := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  simp [hopen]

/- Informal: open full mailbox rejects a plain user payload inline as a plain `DeadLetter`. -/
theorem tell_overflow_refines (status : RustStatusWord)
    (hopen : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok false) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status true .Plain =
      ok (some .PublishPlainDeadLetter) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  simp [hopen, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full]

/- Informal: open full mailbox rejects a suppressed user payload inline as `SuppressedDeadLetter`. -/
theorem tell_overflow_suppressed_refines (status : RustStatusWord)
    (hopen : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok false) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status true .Suppressed =
      ok (some .PublishSuppressedDeadLetter) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  simp [hopen, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full]

/- Informal: closed mailbox refuses a plain user payload inline as a plain `DeadLetter`. -/
theorem tell_stopped_refines (status : RustStatusWord) (queueFull : Bool)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok true) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull .Plain =
      ok (some .PublishPlainDeadLetter) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  simp [hclosed, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide]

/- Informal: closed mailbox refuses a suppressed user payload inline as `SuppressedDeadLetter`. -/
theorem tell_stopped_suppressed_refines (status : RustStatusWord) (queueFull : Bool)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok true) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull .Suppressed =
      ok (some .PublishSuppressedDeadLetter) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  simp [hclosed, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide]

/- Informal: whenever `closed || queueFull` holds, `decide_enqueue` returns `some route`
whose abstraction is `.published true _` (inline on sender, never deferred or dropped). -/
theorem rejected_on_sender (status : RustStatusWord) (closed queueFull : Bool) (payload : UserPayload)
    (hstatus : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok closed)
    (hrej : (closed || queueFull) = true) :
    ∃ route,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull (toRustUserPayload payload) =
        ok (some route) ∧
      absUserEnqueue (some route) = some (.published true (payload == .suppressed)) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  cases closed <;> cases queueFull <;> cases payload
  · simp at hrej
  · simp at hrej
  · exact ⟨.PublishPlainDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl⟩
  · exact ⟨.PublishSuppressedDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl⟩
  · exact ⟨.PublishPlainDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl⟩
  · exact ⟨.PublishSuppressedDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl⟩
  · exact ⟨.PublishPlainDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl⟩
  · exact ⟨.PublishSuppressedDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl⟩

/- Informal: for user payloads (`Plain` / `Suppressed`), `RejectedEnvelopeRoute.decide`
routes `Suppressed` to `PublishSuppressedDeadLetter` and `Plain` to `PublishPlainDeadLetter`. -/
theorem suppressed_routed_as_suppressed_dead_letter (payload : UserPayload) :
    ∃ route,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide (toRustUserPayload payload) = ok route ∧
      (route = .PublishSuppressedDeadLetter ↔ payload = .suppressed) ∧
      (route = .PublishPlainDeadLetter ↔ payload = .plain) := by
  cases payload <;> exact ⟨_, rfl, by simp, by simp⟩

/- Informal: every user tell is accounted for as either accepted (`none`) or
inline-published (`some PublishPlainDeadLetter` / `some PublishSuppressedDeadLetter`). -/
theorem each_tell_accounted_for (status : RustStatusWord) (closed queueFull : Bool) (payload : UserPayload)
    (hstatus : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok closed) :
    ∃ res out,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull (toRustUserPayload payload) = ok res ∧
      absUserEnqueue res = some out ∧
      out = routeUserEnqueue closed queueFull payload := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  cases closed <;> cases queueFull <;> cases payload
  · exact ⟨none, .accepted, by simp [hstatus, toRustUserPayload], rfl, rfl⟩
  · exact ⟨none, .accepted, by simp [hstatus, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩

/- Informal: `decide_enqueue` satisfies `Spec.EnqueueInvariant` across all status/capacity/payload combinations. -/
theorem mailbox_dead_letter_invariant (status : RustStatusWord) (closed queueFull : Bool) (payload : UserPayload)
    (hstatus : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok closed) :
    ∃ res out,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull (toRustUserPayload payload) = ok res ∧
      absUserEnqueue res = some out ∧
      EnqueueInvariant closed queueFull payload out := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  cases closed <;> cases queueFull <;> cases payload
  · exact ⟨none, .accepted, by simp [hstatus, toRustUserPayload], rfl, rfl⟩
  · exact ⟨none, .accepted, by simp [hstatus, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishPlainDeadLetter, .published true false,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩
  · exact ⟨some .PublishSuppressedDeadLetter, .published true true,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide, toRustUserPayload], rfl, rfl⟩

/-- How many dead letters come of a `DeadLetter` after the enqueue, or `none` for a route that no
`DeadLetter` takes. -/
def absDeadLetterEnqueue : Option RustEnvelopeRoute → Option Nat
  | none => some 0
  | some .Drop => some 0
  | some .PublishPlainDeadLetter => some 1
  | some .WrapInPlainDeadLetter => none
  | some .ReplyEmptyIdentity => none
  | some .PublishSuppressedDeadLetter => none

/- Informal: case split on the two bits. A closed mailbox drops a `DeadLetter`, whether it is full or
not, and an open one that is full publishes it as the message of another one. -/
theorem dead_letter_enqueue_refines (status : RustStatusWord) (closed queueFull : Bool)
    (hstatus : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok closed) :
    ∃ res,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue status queueFull .DeadLetter = ok res ∧
      absDeadLetterEnqueue res = some (lettersAboutADeadLetter closed queueFull) := by
  unfold dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_enqueue
  cases closed <;> cases queueFull
  · exact ⟨none, by simp [hstatus], rfl⟩
  · exact ⟨some .PublishPlainDeadLetter,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full], rfl⟩
  · exact ⟨some .Drop,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide], rfl⟩
  · exact ⟨some .Drop,
      by simp [hstatus, dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide], rfl⟩

/- Informal: no bounded queue drops what it refuses, whatever it is (`dispatch/Mailbox.scala:436-450`). -/
theorem full_mailbox_drops_nothing (payload : RustPayloadClass) :
    ∃ route,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full payload = ok route ∧ route ≠ .Drop := by
  cases payload <;> exact ⟨_, rfl, by simp⟩

/- Informal: closed and full differ in a `DeadLetter` only, as the mailbox of the dead letters tells
them apart by nothing else (`dispatch/Mailboxes.scala:69-72`). -/
theorem full_and_closed_differ_in_a_dead_letter_only (payload : RustPayloadClass) :
    dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full payload =
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide payload ↔ payload ≠ .DeadLetter := by
  cases payload <;>
    simp [dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide,
      dispatch.mailbox.rejected_envelope_route.RejectedEnvelopeRoute.decide_full]

/-! ## `MailboxStatusWord` bit transitions -/

/- Informal: a freshly constructed `MailboxStatusWord::new` is open (`0#u32`). -/
theorem status_new_is_open :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.new = ok 0#u32 := by
  rfl

/- Informal: a closed status word can never be scheduled regardless of queue state. -/
theorem status_closed_never_can_be_scheduled (status : RustStatusWord) (hasMessages hasSystem : Bool)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok true) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled status hasMessages hasSystem = ok false := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled
  simp [hclosed]

/- Informal: an open suspended status word can be scheduled iff it has system messages. -/
theorem status_suspended_requires_system_messages (status : RustStatusWord) (hasMessages hasSystem : Bool)
    (hopen : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok false)
    (hsusp : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_suspended status = ok true) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled status hasMessages hasSystem = ok hasSystem := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled
  simp [hopen, hsusp]

/- Informal: an open unsuspended status word can be scheduled iff either queue has work. -/
theorem status_open_unsuspended_can_be_scheduled (status : RustStatusWord) (hasMessages hasSystem : Bool)
    (hopen : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok false)
    (hunsusp : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_suspended status = ok false) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled status hasMessages hasSystem =
      ok (hasMessages || hasSystem) := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled
  cases hasMessages <;> simp [hopen, hunsusp]

/- Informal: a closed status word always refuses `suspend_step`. -/
theorem status_closed_refuses_suspend (status : RustStatusWord)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok true) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_step status = ok none := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_step
  simp [hclosed]

/- Informal: a closed status word always refuses `resume_step`. -/
theorem status_closed_refuses_resume (status : RustStatusWord)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed status = ok true) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.resume_step status = ok none := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.resume_step
  simp [hclosed]

end MailboxRouting.Proofs
