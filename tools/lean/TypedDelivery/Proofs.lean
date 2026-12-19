import TypedDelivery.Generated

/-! Demand and confirmation boundaries of the extracted DeliveryWindow.
The four-slot examples follow typed_delivery.qnt and the twenty-slot
examples cover the window used by ReliableDeliverySpec. -/
namespace TypedDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain.delivery

theorem exhausted_has_no_demand (w : DeliveryWindow) (sent : U64)
    (h : ¬ sent < w.through) :
    w.next sent = ok none := by
  simp [DeliveryWindow.next, h]

theorem initial_request :
    DeliveryWindow.next ⟨0#u64, 1#u64⟩ 0#u64 = ok (some 1#u64) := by
  rfl

theorem first_delivery_opens_window :
    DeliveryWindow.open 4#u32 = ok ⟨0#u64, 4#u64⟩ := by
  rfl

theorem first_confirmation_preserves_limit :
    DeliveryWindow.confirm ⟨0#u64, 4#u64⟩ 1#u64 4#u32 = ok ⟨1#u64, 4#u64⟩ := by
  rfl

theorem half_window_renews_demand :
    DeliveryWindow.confirm ⟨1#u64, 4#u64⟩ 2#u64 4#u32 = ok ⟨2#u64, 6#u64⟩ := by
  rfl

theorem before_half_no_renewal :
    DeliveryWindow.confirm ⟨1#u64, 20#u64⟩ 9#u64 20#u32 = ok ⟨1#u64, 20#u64⟩ := by
  rfl

theorem tenth_confirmation_extends_to_thirty :
    DeliveryWindow.confirm ⟨1#u64, 20#u64⟩ 10#u64 20#u32 = ok ⟨10#u64, 30#u64⟩ := by
  rfl

end TypedDelivery.Proofs
