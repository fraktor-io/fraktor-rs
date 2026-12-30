/-
Proofs about `crates/actor/domain/src/io/udp/send_slot.rs` against `Spec.lean`, which translates the sends of
`crates/actor/kernel/specs/interface/udp_transfer_contract.qnt` and
`crates/actor/kernel/specs/interface/udp_connected_contract.qnt`.

Every theorem holds for every state of the slot and for a host with any number of answers.
-/
import UdpSending.Funs
import UdpSending.Spec

namespace UdpSending.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain UdpSending.Spec
open io.udp.send_attempt io.udp.send_offer io.udp.send_slot

/-- Whether a datagram waits. -/
def waits : SendSlot → Bool
  | .Free => false
  | .Held | .Retried => true

/-- The offer that an answer of the slot stands for. -/
def offerOf : SendOffer → Offer
  | .Take => .take
  | .Acknowledge => .acknowledge
  | .Refuse => .refuse

/-- `Ends hasRetry slot answers told`: the writer hears `told` when the host answers the tries with `answers`
in turn. -/
inductive Ends (hasRetry : Bool) : SendSlot → List Bool → Option Bool → Prop where
  | waits {slot} : Ends hasRetry slot [] none
  | done {slot next isSent rest} : SendSlot.attempted slot isSent hasRetry = ok (some .Done, next) →
      Ends hasRetry slot (isSent :: rest) (some true)
  | fails {slot next isSent rest} : SendSlot.attempted slot isSent hasRetry = ok (some .Fail, next) →
      Ends hasRetry slot (isSent :: rest) (some false)
  | later {slot next isSent rest told} : SendSlot.attempted slot isSent hasRetry = ok (some .TryLater, next) →
      Ends hasRetry next rest told → Ends hasRetry slot (isSent :: rest) told

/- The answer to a datagram, and the slot after it: a datagram that is taken waits, and nothing else changes
   the slot (`WithUdpSend.scala:47-55`, `UdpConnection.scala:116-126`). -/
theorem offer_refines (slot : SendSlot) (isEmpty : Bool) :
    SendSlot.offer slot isEmpty ⦃ offer next =>
      offerOf offer = answer (waits slot) isEmpty ∧
      (if offerOf offer = .take then next = .Held else next = slot) ⦄ := by
  cases slot <;> cases isEmpty <;>
    simp [SendSlot.offer, WP.spec_ok, offerOf, answer, waits]

private theorem ends_nil (hasRetry : Bool) (slot : SendSlot) (told : Option Bool) :
    Ends hasRetry slot [] told ↔ told = none :=
  ⟨fun h => by cases h; rfl, fun h => h ▸ .waits⟩

private theorem ends_cons (hasRetry : Bool) (slot : SendSlot) (isSent : Bool) (rest : List Bool)
    (told : Option Bool) :
    Ends hasRetry slot (isSent :: rest) told ↔
      (∃ next, SendSlot.attempted slot isSent hasRetry = ok (some .Done, next) ∧ told = some true) ∨
      (∃ next, SendSlot.attempted slot isSent hasRetry = ok (some .Fail, next) ∧ told = some false) ∨
      ∃ next, SendSlot.attempted slot isSent hasRetry = ok (some .TryLater, next) ∧ Ends hasRetry next rest told := by
  constructor
  · rintro (- | h | h | ⟨h, hrest⟩)
    · exact .inl ⟨_, h, rfl⟩
    · exact .inr (.inl ⟨_, h, rfl⟩)
    · exact .inr (.inr ⟨_, h, hrest⟩)
  · rintro (⟨_, h, rfl⟩ | ⟨_, h, rfl⟩ | ⟨_, h, hrest⟩)
    · exact .done h
    · exact .fails h
    · exact .later h hrest

/- A datagram is acknowledged when the host takes it within the tries of its socket, fails after the last of
   them, and waits until then. No answer after that matters
   (`WithUdpSend.scala:95-111`, `UdpConnection.scala:150-167`). -/
theorem tries_refine (hasPeer : Bool) (answers : List Bool) (told : Option Bool) :
    Ends (!hasPeer) .Held answers told ↔ told = ending (tries hasPeer) answers := by
  rcases answers with _ | ⟨first, _ | ⟨second, rest⟩⟩ <;> cases hasPeer <;>
    (try cases first) <;> (try cases second) <;>
    simp [ends_nil, ends_cons, SendSlot.attempted, ending, tries]

/- The first answer of the host ends a datagram of a connected socket (`UdpConnection.scala:150-167`). -/
theorem connected_asks_once (isSent : Bool) (rest : List Bool) (told : Option Bool) :
    Ends false .Held (isSent :: rest) told ↔ told = some isSent := by
  cases isSent <;> simp [ends_cons, SendSlot.attempted]

/- An answer that ends a datagram frees the slot, and one that does not keeps it. Without a datagram nothing
   ends (`WithUdpSend.scala:83,103-111`, `UdpConnection.scala:166`). -/
theorem attempted_frees (slot : SendSlot) (isSent hasRetry : Bool) :
    SendSlot.attempted slot isSent hasRetry ⦃ attempt next =>
      (attempt = none ↔ slot = .Free) ∧ (waits next = true ↔ attempt = some .TryLater) ⦄ := by
  cases slot <;> cases isSent <;> cases hasRetry <;> simp [SendSlot.attempted, WP.spec_ok, waits]

/- After a lookup that fails, the next datagram has all its tries (`WithUdpSend.scala:65-77`). -/
theorem clear_forgets_the_retry (slot : SendSlot) :
    SendSlot.clear slot ⦃ next => next = .Free ⦄ ∧
      SendSlot.offer .Free false = ok (.Take, .Held) := by
  simp [SendSlot.clear, SendSlot.offer, WP.spec_ok]

end UdpSending.Proofs
