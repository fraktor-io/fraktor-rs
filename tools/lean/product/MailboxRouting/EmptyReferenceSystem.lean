/-
Proofs about `EmptyReferenceSystemRoute`
(`crates/actor/kernel-domain/src/dispatch/mailbox/empty_reference_system_route.rs`, Issue #2572),
against the Spec translated from
`crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt`:

| item of the Quint spec | theorem |
|---|---|
| `received` as `send` uses it | `empty_reference_system_send_refines` |
| `contractHolds` of what `received` gives | `empty_reference_system_received_keeps_contract` |
| `invariant` | `empty_reference_system_invariant` |

The kernel classifies the message, compares both ends of a `Watch` with the reference, and does
what the route says.
-/
import RestartHistory.Funs
import MailboxRouting.Proofs

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev RustEmptySystemRoute := dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute

/-- What the kernel does for a route: the notices that the watcher gets, and the letter. -/
def absEmptySystemRoute : RustEmptySystemRoute → Nat × Option EmptyRefSystem.Letter
  | .Ignore => (0, none)
  | .ReplyDeathWatchNotification => (1, none)
  | .PublishSuppressedDeadLetter =>
    (0, some { suppressed := true, sender := .deadLetters, recipient := .emptyRef })

/- Informal: case split on the 10 kinds and the 3 * 3 parties; both sides compute. -/
theorem empty_reference_system_send_refines (kind : RustSystemKind) (watchee watcher : EmptyRefSystem.Party) :
    ∃ route,
      dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide kind
        (decide (watchee = .emptyRef)) (decide (watcher = .emptyRef)) = ok route ∧
      absEmptySystemRoute route =
        ((EmptyRefSystem.received (absSystemKind kind) watchee watcher).notices,
          (EmptyRefSystem.received (absSystemKind kind) watchee watcher).letter) := by
  cases kind <;> cases watchee <;> cases watcher <;> exact ⟨_, rfl, rfl⟩

/- Informal: the three parts hold for `received` by a case split on its arguments. -/
theorem empty_reference_system_received_keeps_contract (kind : SystemKind)
    (watchee watcher : EmptyRefSystem.Party) :
    EmptyRefSystem.ContractHolds (EmptyRefSystem.received kind watchee watcher) := by
  unfold EmptyRefSystem.ContractHolds EmptyRefSystem.OnlyAWatchBySomebodyElseIsAnswered
    EmptyRefSystem.SuppressedMessagesNameTheReference EmptyRefSystem.OthersPublishNothing
  cases kind <;> cases watchee <;> cases watcher <;> decide

/- Informal: `decide` computes `received`, which keeps the contract. -/
theorem empty_reference_system_invariant (kind : RustSystemKind) (watchee watcher : EmptyRefSystem.Party) :
    ∃ route,
      dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide kind
        (decide (watchee = .emptyRef)) (decide (watcher = .emptyRef)) = ok route ∧
      EmptyRefSystem.ContractHolds
        { kind := absSystemKind kind, watchee, watcher, notices := (absEmptySystemRoute route).1,
          letter := (absEmptySystemRoute route).2 } := by
  obtain ⟨route, hroute, habs⟩ := empty_reference_system_send_refines kind watchee watcher
  refine ⟨route, hroute, ?_⟩
  rw [habs]
  have hkept := empty_reference_system_received_keeps_contract (absSystemKind kind) watchee watcher
  cases kind <;> cases watchee <;> cases watcher <;> exact hkept

end MailboxRouting.Proofs
