/-
Proofs about `EmptyReferenceRoute`
(`crates/actor/kernel-domain/src/dispatch/mailbox/empty_reference_route.rs`, Issue #2395), against
the Spec translated from `crates/actor/bundle/specs/interface/empty_ref_routing_contract.qnt`:

| Quint spec | item | theorem |
|---|---|---|
| `empty_ref_routing.qnt` | `route` as `tell` uses it | `empty_reference_tell_refines` |
| `empty_ref_routing.qnt` | `selectNobody` | `empty_reference_select_nobody_refines` |
| `empty_ref_routing.qnt` | `identifyAnswered` | `empty_reference_identify_answered` |
| `empty_ref_routing.qnt` | `deadLetterNotPublishedAgain` | `empty_reference_dead_letter_not_published_again` |
| `empty_ref_routing.qnt` | `suppressedPublished` | `empty_reference_suppressed_published` |
| `empty_ref_routing.qnt` | `othersPublished` | `empty_reference_others_published` |
| `empty_ref_routing.qnt` | `atMostOne` | `empty_reference_at_most_one` |
| `empty_ref_routing.qnt` | `invariant` | `empty_reference_invariant` |

The kernel only classifies the message and does what the route says.
-/
import RestartHistory.Funs
import MailboxRouting.Spec

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev RustEmptyRoute := dispatch.mailbox.empty_reference_route.EmptyReferenceRoute
abbrev RustCarriage := dispatch.mailbox.selection_carriage.SelectionCarriage

/-- Abstraction from Rust `EnvelopePayloadClass` to `Spec.EmptyRef.Payload`. -/
def absEmptyPayload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass → EmptyRef.Payload
  | .DeadLetter => .deadLetter
  | .SuppressedDeadLetter => .suppressedDeadLetter
  | .Identify => .identify
  | .Suppressed => .suppressed
  | .Plain => .plain

/-- Abstraction from Rust `SelectionCarriage` to `Spec.EmptyRef.Carriage`. -/
def absCarriage : RustCarriage → EmptyRef.Carriage
  | .Direct => .direct
  | .Selected => .selected
  | .FannedOut => .fannedOut

/-- What the kernel does for a route. -/
def absEmptyRoute : RustEmptyRoute → EmptyRef.Outcome
  | .Ignore => .nothing
  | .ReplyEmptyIdentity => .answer
  | .PublishSuppressedDeadLetter => .quiet
  | .PublishPlainDeadLetter => .plain

/-- The message that the arguments of `decide` describe. -/
def absSent (inDeadLetter : Bool) (carriage : RustCarriage)
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass) : EmptyRef.Sent :=
  { inDeadLetter, carriage := absCarriage carriage, payload := absEmptyPayload payload }

/- Informal: case split on the 2 * 3 * 5 arguments; both sides compute. -/
theorem empty_reference_tell_refines (inDeadLetter : Bool) (carriage : RustCarriage)
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage payload = ok route ∧
      absEmptyRoute route = EmptyRef.route (absSent inDeadLetter carriage payload) := by
  cases inDeadLetter <;> cases carriage <;> cases payload <;> exact ⟨_, rfl, rfl⟩

/- Informal: `route_unresolved` asks for a selection that did not spread. -/
theorem empty_reference_select_nobody_refines
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide false .Selected payload = ok route ∧
      absEmptyRoute route =
        EmptyRef.route { inDeadLetter := false, carriage := .selected, payload := absEmptyPayload payload } :=
  empty_reference_tell_refines false .Selected payload

/- Informal: the five parts hold for `route` by a case split on its argument. -/
theorem empty_reference_route_keeps_invariant (m : EmptyRef.Sent) :
    EmptyRef.Invariant m (EmptyRef.route m) := by
  obtain ⟨inDeadLetter, carriage, payload⟩ := m
  unfold EmptyRef.Invariant EmptyRef.IdentifyAnswered EmptyRef.DeadLetterNotPublishedAgain
    EmptyRef.SuppressedPublished EmptyRef.OthersPublished EmptyRef.AtMostOne
  cases inDeadLetter <;> cases carriage <;> cases payload <;> decide

/- Informal: `decide` computes `route`, which keeps the invariant. -/
theorem empty_reference_invariant (inDeadLetter : Bool) (carriage : RustCarriage)
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage payload = ok route ∧
      EmptyRef.Invariant (absSent inDeadLetter carriage payload) (absEmptyRoute route) := by
  obtain ⟨route, hroute, habs⟩ := empty_reference_tell_refines inDeadLetter carriage payload
  exact ⟨route, hroute, habs ▸ empty_reference_route_keeps_invariant _⟩

/- Informal: an `Identify` is answered unless a selection that spread carries it. -/
theorem empty_reference_identify_answered (inDeadLetter : Bool) (carriage : RustCarriage) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage .Identify = ok route ∧
      absEmptyRoute route = if absCarriage carriage = .fannedOut then .nothing else .answer := by
  obtain ⟨route, hroute, hinv⟩ := empty_reference_invariant inDeadLetter carriage .Identify
  exact ⟨route, hroute, hinv.1 rfl⟩

/- Informal: a `DeadLetter` told to an empty reference never publishes an ordinary message again. -/
theorem empty_reference_dead_letter_not_published_again
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass)
    (hsuppressed : absEmptyPayload payload ≠ .suppressed) (hidentify : absEmptyPayload payload ≠ .identify) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide true .Direct payload = ok route ∧
      absEmptyRoute route = .nothing := by
  obtain ⟨route, hroute, hinv⟩ := empty_reference_invariant true .Direct payload
  exact ⟨route, hroute, hinv.2.1 rfl rfl hsuppressed hidentify⟩

/- Informal: a suppressed message is published as such wherever it comes from. -/
theorem empty_reference_suppressed_published (inDeadLetter : Bool) (carriage : RustCarriage) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage .Suppressed = ok route ∧
      absEmptyRoute route = .quiet := by
  obtain ⟨route, hroute, hinv⟩ := empty_reference_invariant inDeadLetter carriage .Suppressed
  exact ⟨route, hroute, hinv.2.2.1 rfl⟩

/- Informal: every other message is published as a plain dead letter. -/
theorem empty_reference_others_published (inDeadLetter : Bool) (carriage : RustCarriage)
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass)
    (hsuppressed : absEmptyPayload payload ≠ .suppressed) (hidentify : absEmptyPayload payload ≠ .identify)
    (hopened : ¬ (inDeadLetter = true ∧ absCarriage carriage = .direct)) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage payload = ok route ∧
      absEmptyRoute route = .plain := by
  obtain ⟨route, hroute, hinv⟩ := empty_reference_invariant inDeadLetter carriage payload
  exact ⟨route, hroute, hinv.2.2.2.1 hsuppressed hidentify hopened⟩

/- Informal: one message leads to at most one answer or event. -/
theorem empty_reference_at_most_one (inDeadLetter : Bool) (carriage : RustCarriage)
    (payload : dispatch.mailbox.envelope_payload_class.EnvelopePayloadClass) :
    ∃ route,
      dispatch.mailbox.empty_reference_route.EmptyReferenceRoute.decide inDeadLetter carriage payload = ok route ∧
      EmptyRef.AtMostOne (absEmptyRoute route) := by
  obtain ⟨route, hroute, hinv⟩ := empty_reference_invariant inDeadLetter carriage payload
  exact ⟨route, hroute, hinv.2.2.2.2⟩

end MailboxRouting.Proofs
