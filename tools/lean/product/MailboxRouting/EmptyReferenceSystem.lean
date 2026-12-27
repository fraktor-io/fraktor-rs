/-
Proofs about `EmptyReferenceSystemRoute`
(`crates/actor/kernel-domain/src/dispatch/mailbox/empty_reference_system_route.rs`, Issues #2572 and #3241),
against the Spec translated from
`crates/actor/kernel/specs/boundary/empty_ref_system_message_boundary.qnt`:

| item of the Quint spec | theorem |
|---|---|
| `received` as `send` uses it | `empty_reference_system_send_refines` |
| `contractHolds` of what `received` gives | `empty_reference_system_received_keeps_contract` |
| `invariant` | `empty_reference_system_invariant` |

`target` is an empty reference or dead letters. The kernel classifies the message, compares both ends
of a `Watch` with the target, takes `decide` or `decide_at_dead_letters`, and does what the route says.
-/
import RestartHistory.Funs
import MailboxRouting.Proofs

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev RustEmptySystemRoute := dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute

/-- The two references that the model sends to (`TARGETS`). -/
inductive Target where
  | emptyRef
  | deadLetters

def Target.party : Target → EmptyRefSystem.Party
  | .emptyRef => .emptyRef
  | .deadLetters => .deadLetters

/-- The decision that the kernel takes at `target`. -/
def decideAt (target : Target) (kind : RustSystemKind) (watchee watcher : EmptyRefSystem.Party) :
    Result RustEmptySystemRoute :=
  match target with
  | .emptyRef =>
    dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide kind
      (decide (watchee = .emptyRef)) (decide (watcher = .emptyRef))
  | .deadLetters =>
    dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide_at_dead_letters kind
      (decide (watchee = .deadLetters)) (decide (watcher = .deadLetters))

/-- What the kernel does for a route: the notices that `otherRef` gets, and the letter. An answer to
one of the two references is a `DeathWatchNotification` that it publishes. -/
def absEmptySystemRoute (target watcher : EmptyRefSystem.Party) :
    RustEmptySystemRoute → Nat × Option EmptyRefSystem.Letter
  | .Ignore => (0, none)
  | .ReplyDeathWatchNotification =>
    if watcher = .otherRef then (1, none)
    else (0, some { suppressed := true, sender := .deadLetters, recipient := watcher })
  | .PublishSuppressedDeadLetter => (0, some { suppressed := true, sender := .deadLetters, recipient := target })

/- Informal: case split on the 2 targets, the 10 kinds and the 3 * 3 parties; both sides compute. -/
theorem empty_reference_system_send_refines (target : Target) (kind : RustSystemKind)
    (watchee watcher : EmptyRefSystem.Party) :
    ∃ route, decideAt target kind watchee watcher = ok route ∧
      absEmptySystemRoute target.party watcher route =
        ((EmptyRefSystem.received target.party (absSystemKind kind) watchee watcher).notices,
          (EmptyRefSystem.received target.party (absSystemKind kind) watchee watcher).letter) := by
  cases target <;> cases kind <;> cases watchee <;> cases watcher <;>
    simp [decideAt, absEmptySystemRoute, Target.party, absSystemKind, EmptyRefSystem.received,
      EmptyRefSystem.answered, EmptyRefSystem.suppressedTo,
      dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide,
      dispatch.mailbox.empty_reference_system_route.EmptyReferenceSystemRoute.decide_at_dead_letters]

/- Informal: the four parts hold for `received` by a case split on its arguments. -/
theorem empty_reference_system_received_keeps_contract (target : Target) (kind : SystemKind)
    (watchee watcher : EmptyRefSystem.Party) :
    EmptyRefSystem.ContractHolds (EmptyRefSystem.received target.party kind watchee watcher) := by
  cases target <;> cases kind <;> cases watchee <;> cases watcher <;> decide

/- Informal: the decision computes `received`, which keeps the contract. -/
theorem empty_reference_system_invariant (target : Target) (kind : RustSystemKind)
    (watchee watcher : EmptyRefSystem.Party) :
    ∃ route, decideAt target kind watchee watcher = ok route ∧
      EmptyRefSystem.ContractHolds
        { target := target.party, kind := absSystemKind kind, watchee, watcher,
          notices := (absEmptySystemRoute target.party watcher route).1,
          letter := (absEmptySystemRoute target.party watcher route).2 } := by
  obtain ⟨route, hroute, habs⟩ := empty_reference_system_send_refines target kind watchee watcher
  refine ⟨route, hroute, ?_⟩
  rw [habs]
  have hkept := empty_reference_system_received_keeps_contract target (absSystemKind kind) watchee watcher
  cases target <;> cases kind <;> cases watchee <;> cases watcher <;> exact hkept

end MailboxRouting.Proofs
