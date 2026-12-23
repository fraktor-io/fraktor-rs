import TypedDelivery.Generated

/-! Demand and confirmation boundaries of the extracted DeliveryWindow.
Translated from `crates/actor/typed/specs/typed_delivery.qnt`
(actions `send`, `confirm`, `restart` and `replaced`; invariant `invariant`).
The four-slot examples follow the Quint model and the twenty-slot
examples cover the window used by ReliableDeliverySpec. A replacement
consumer opens its window at the first unconfirmed sequence, and the
producer keeps the highest requested limit from any consumer. An Ack
(`confirm` in `crates/actor/typed/specs/typed_delivery_ask.qnt`)
raises the confirmation and never changes the demand.

`DeliveryArrival.decide` is the choice of `arrive` in
`crates/actor/typed/specs/typed_delivery_producer_change.qnt` for one message
while no delivery is in flight. -/
namespace TypedDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain.delivery_window
open fraktor_actor_typed_domain.delivery_arrival

private theorem cast_u64_2 : UScalar.cast .U64 2#u32 = 2#u64 := by
  apply UScalar.eq_of_val_eq
  simp [UScalar.cast_val_eq]

private theorem cast_u64_4 : UScalar.cast .U64 4#u32 = 4#u64 := by
  apply UScalar.eq_of_val_eq
  simp [UScalar.cast_val_eq]

private theorem cast_u64_10 : UScalar.cast .U64 10#u32 = 10#u64 := by
  apply UScalar.eq_of_val_eq
  simp [UScalar.cast_val_eq]

private theorem cast_u64_20 : UScalar.cast .U64 20#u32 = 20#u64 := by
  apply UScalar.eq_of_val_eq
  simp [UScalar.cast_val_eq]

private theorem add_zero_one : (0#u64 + 1#u64 : Result U64) = ok 1#u64 := by
  have hLtNum : Add.add 0 1 < 18446744073709551616 := by decide
  simp [HAdd.hAdd, UScalar.add, UScalar.tryMk, UScalar.tryMkOpt, hLtNum]

private theorem div_u32_4_2 : (4#u32 / 2#u32 : Result U32) = ok 2#u32 := by
  obtain ⟨q, hq, hval⟩ := UScalar.div_spec (x := 4#u32) (y := 2#u32) (by decide)
  have hq2 : q = 2#u32 := UScalar.eq_of_val_eq (by rw [hval]; decide)
  rw [hq, hq2]

private theorem div_u32_20_2 : (20#u32 / 2#u32 : Result U32) = ok 10#u32 := by
  obtain ⟨q, hq, hval⟩ := UScalar.div_spec (x := 20#u32) (y := 2#u32) (by decide)
  have hq2 : q = 10#u32 := UScalar.eq_of_val_eq (by rw [hval]; decide)
  rw [hq, hq2]

private theorem sub_u64_4_2 : (4#u64 - 2#u64 : Result U64) = ok 2#u64 := by
  change UScalar.sub 4#u64 2#u64 = ok 2#u64
  unfold UScalar.sub
  have hnot : ¬ (4#u64).val < (2#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

private theorem sub_u64_20_9 : (20#u64 - 9#u64 : Result U64) = ok 11#u64 := by
  change UScalar.sub 20#u64 9#u64 = ok 11#u64
  unfold UScalar.sub
  have hnot : ¬ (20#u64).val < (9#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

private theorem sub_u64_20_10 : (20#u64 - 10#u64 : Result U64) = ok 10#u64 := by
  change UScalar.sub 20#u64 10#u64 = ok 10#u64
  unfold UScalar.sub
  have hnot : ¬ (20#u64).val < (10#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

private theorem sub_u64_60_42 : (60#u64 - 42#u64 : Result U64) = ok 18#u64 := by
  change UScalar.sub 60#u64 42#u64 = ok 18#u64
  unfold UScalar.sub
  have hnot : ¬ (60#u64).val < (42#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

private theorem sub_u64_60_50 : (60#u64 - 50#u64 : Result U64) = ok 10#u64 := by
  change UScalar.sub 60#u64 50#u64 = ok 10#u64
  unfold UScalar.sub
  have hnot : ¬ (60#u64).val < (50#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

private theorem sat_add_4_2 : core.num.U64.saturating_add 4#u64 2#u64 = 6#u64 := by
  apply UScalar.eq_of_val_eq
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  norm_num

private theorem sat_add_20_10 : core.num.U64.saturating_add 20#u64 10#u64 = 30#u64 := by
  apply UScalar.eq_of_val_eq
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  norm_num

private theorem sat_sub_41_1 : core.num.U64.saturating_sub 41#u64 1#u64 = 40#u64 := by
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, core.num.U64.saturating_sub, UScalar.saturating_sub, BitVec.toNat_ofNat]
  norm_num

private theorem sat_add_40_20 : core.num.U64.saturating_add 40#u64 20#u64 = 60#u64 := by
  apply UScalar.eq_of_val_eq
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  norm_num

private theorem sat_add_60_10 : core.num.U64.saturating_add 60#u64 10#u64 = 70#u64 := by
  apply UScalar.eq_of_val_eq
  have hm : UScalar.max UScalarTy.U64 = 2 ^ 64 - 1 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  norm_num

theorem exhausted_has_no_demand (w : DeliveryWindow) (sent : U64)
    (h : ¬ sent < w.through) :
    w.next sent = ok none := by
  simp [DeliveryWindow.next, h]

theorem initial_request :
    DeliveryWindow.next ⟨0#u64, 1#u64, 1#u64⟩ 0#u64 = ok (some 1#u64) := by
  unfold DeliveryWindow.next
  have hlt : (0#u64 : U64) < 1#u64 := by decide
  simp [hlt, add_zero_one, bind_ok]

theorem first_delivery_opens_window :
    DeliveryWindow.open 4#u32 = ok ⟨0#u64, 4#u64, 1#u64⟩ := by
  unfold DeliveryWindow.open
  simp [lift, bind_ok, cast_u64_4]

theorem first_confirmation_preserves_limit :
    DeliveryWindow.confirm ⟨0#u64, 4#u64, 1#u64⟩ 1#u64 4#u32 = ok ⟨1#u64, 4#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_4_2]

theorem half_window_renews_demand :
    DeliveryWindow.confirm ⟨1#u64, 4#u64, 1#u64⟩ 2#u64 4#u32 = ok ⟨2#u64, 6#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_4_2, cast_u64_2, cast_u64_4, sub_u64_4_2, sat_add_4_2]

theorem before_half_no_renewal :
    DeliveryWindow.confirm ⟨1#u64, 20#u64, 1#u64⟩ 9#u64 20#u32 = ok ⟨1#u64, 20#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, cast_u64_20, sub_u64_20_9]

theorem tenth_confirmation_extends_to_thirty :
    DeliveryWindow.confirm ⟨1#u64, 20#u64, 1#u64⟩ 10#u64 20#u32 = ok ⟨10#u64, 30#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, cast_u64_20, sub_u64_20_10, sat_add_20_10]

theorem restarted_window_opens_at_first_unconfirmed :
    DeliveryWindow.open_at 41#u64 20#u32 = ok ⟨0#u64, 60#u64, 41#u64⟩ := by
  unfold DeliveryWindow.open_at
  simp [lift, bind_ok, cast_u64_20, sat_sub_41_1, sat_add_40_20]

theorem restarted_first_confirmation_acknowledges :
    DeliveryWindow.confirm ⟨0#u64, 60#u64, 41#u64⟩ 41#u64 20#u32 = ok ⟨41#u64, 60#u64, 41#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2]

theorem restarted_next_confirmation_preserves_limit :
    DeliveryWindow.confirm ⟨41#u64, 60#u64, 41#u64⟩ 42#u64 20#u32 = ok ⟨41#u64, 60#u64, 41#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, sub_u64_60_42]

theorem restarted_half_window_renews_demand :
    DeliveryWindow.confirm ⟨41#u64, 60#u64, 41#u64⟩ 50#u64 20#u32 = ok ⟨50#u64, 70#u64, 41#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, cast_u64_20, sub_u64_60_50, sub_u64_20_10, sat_add_60_10]

theorem request_keeps_latest_confirmation :
    DeliveryWindow.apply_request ⟨40#u64, 60#u64, 1#u64⟩ ⟨0#u64, 60#u64, 41#u64⟩ =
      ok ⟨40#u64, 60#u64, 41#u64⟩ := by
  unfold DeliveryWindow.apply_request
  simp

theorem request_advances_confirmation :
    DeliveryWindow.apply_request ⟨40#u64, 60#u64, 1#u64⟩ ⟨41#u64, 60#u64, 41#u64⟩ =
      ok ⟨41#u64, 60#u64, 41#u64⟩ := by
  unfold DeliveryWindow.apply_request
  simp

theorem late_request_raises_limit :
    DeliveryWindow.apply_request ⟨1#u64, 5#u64, 2#u64⟩ ⟨2#u64, 6#u64, 1#u64⟩ =
      ok ⟨2#u64, 6#u64, 1#u64⟩ := by
  unfold DeliveryWindow.apply_request
  simp

theorem lower_request_keeps_limit :
    DeliveryWindow.apply_request ⟨2#u64, 6#u64, 1#u64⟩ ⟨1#u64, 5#u64, 2#u64⟩ =
      ok ⟨2#u64, 6#u64, 2#u64⟩ := by
  unfold DeliveryWindow.apply_request
  simp

theorem acknowledgement_confirms_highest (w : DeliveryWindow) (seq : U64) :
    ∃ w', w.acknowledge seq = ok w' ∧ w'.confirmed.val = max w.confirmed.val seq.val := by
  unfold DeliveryWindow.acknowledge
  by_cases h : w.confirmed < seq
  · have hv : w.confirmed.val ≤ seq.val := by scalar_tac
    simp [h, Nat.max_eq_right hv]
  · have hv : seq.val ≤ w.confirmed.val := by scalar_tac
    simp [h, Nat.max_eq_left hv]

theorem acknowledgement_keeps_demand (w : DeliveryWindow) (seq : U64) :
    ∃ w', w.acknowledge seq = ok w' ∧ w'.through = w.through ∧ w'.first = w.first := by
  unfold DeliveryWindow.acknowledge
  by_cases h : w.confirmed < seq <;> simp [h]

private theorem sub_of_lt (received seq : U64) (h : received.val < seq.val) :
    ∃ d, (seq - received : Result U64) = ok d ∧ d.val = seq.val - received.val := by
  have hnot : ¬ seq.val < received.val := by scalar_tac
  refine ⟨⟨BitVec.ofNat _ (seq.val - received.val)⟩, ?_, ?_⟩
  · change UScalar.sub seq received = _
    unfold UScalar.sub
    simp only [hnot, ↓reduceIte]
  · have hb : seq.val < 2 ^ UScalarTy.U64.numBits := seq.bv.isLt
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)

/-- The consumer switches producers on a first message of another producer, and only then. -/
theorem arrival_associates_iff (received seq : U64) (first associated registering : Bool) :
    DeliveryArrival.decide received seq first associated registering = ok .Associate ↔
      associated = false ∧ first = true := by
  unfold DeliveryArrival.decide
  cases associated <;> cases first <;> cases registering <;> simp
  all_goals
    by_cases h : received.val < seq.val
    · obtain ⟨d, hd, hv⟩ := sub_of_lt received seq h
      by_cases h1 : d = 1#u64 <;> simp [h, hd, h1]
    · simp [h]

/-- The next message in sequence is delivered only from the associated producer, and only
while the consumer does not register to another one. -/
theorem arrival_is_next_iff (received seq : U64) (first associated registering : Bool) :
    DeliveryArrival.decide received seq first associated registering = ok .Next ↔
      associated = true ∧ registering = false ∧ seq.val = received.val + 1 := by
  unfold DeliveryArrival.decide
  cases associated <;> cases first <;> cases registering <;> simp
  all_goals
    by_cases h : received.val < seq.val
    · obtain ⟨d, hd, hv⟩ := sub_of_lt received seq h
      by_cases h1 : d = 1#u64
      · subst h1
        simp [h, hd]
        scalar_tac
      · have hne : d.val ≠ 1 := fun he => h1 (UScalar.eq_of_val_eq (by simpa using he))
        simp [h, hd, h1]
        scalar_tac
    · simp [h]
      scalar_tac

/-- Every other message is discarded, so the decision never fails. -/
theorem arrival_discards_otherwise (received seq : U64) (first associated registering : Bool)
    (hAssociate : ¬ (associated = false ∧ first = true))
    (hNext : ¬ (associated = true ∧ registering = false ∧ seq.val = received.val + 1)) :
    DeliveryArrival.decide received seq first associated registering = ok .Discard := by
  rw [← arrival_associates_iff received seq first associated registering] at hAssociate
  rw [← arrival_is_next_iff received seq first associated registering] at hNext
  revert hAssociate hNext
  unfold DeliveryArrival.decide
  cases associated <;> cases first <;> cases registering <;> simp
  all_goals
    by_cases h : received.val < seq.val
    · obtain ⟨d, hd, hv⟩ := sub_of_lt received seq h
      by_cases h1 : d = 1#u64 <;> simp [h, hd, h1]
    · simp [h]

end TypedDelivery.Proofs
