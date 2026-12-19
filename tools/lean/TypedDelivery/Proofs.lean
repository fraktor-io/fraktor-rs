import TypedDelivery.Generated

/-! Demand and confirmation boundaries of the extracted DeliveryWindow.
The four-slot examples follow typed_delivery.qnt and the twenty-slot
examples cover the window used by ReliableDeliverySpec. -/
namespace TypedDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain.delivery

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

private theorem sub_u64_4_1 : (4#u64 - 1#u64 : Result U64) = ok 3#u64 := by
  change UScalar.sub 4#u64 1#u64 = ok 3#u64
  unfold UScalar.sub
  have hnot : ¬ (4#u64).val < (1#u64).val := by decide
  simp only [hnot, ↓reduceIte]
  apply congrArg ok
  apply UScalar.eq_of_val_eq
  simp only [UScalar.val, BitVec.toNat_ofNat]
  norm_num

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

theorem exhausted_has_no_demand (w : DeliveryWindow) (sent : U64)
    (h : ¬ sent < w.through) :
    w.next sent = ok none := by
  simp [DeliveryWindow.next, h]

theorem initial_request :
    DeliveryWindow.next ⟨0#u64, 1#u64⟩ 0#u64 = ok (some 1#u64) := by
  unfold DeliveryWindow.next
  have hlt : (0#u64 : U64) < 1#u64 := by decide
  simp [hlt, add_zero_one, bind_ok]

theorem first_delivery_opens_window :
    DeliveryWindow.open 4#u32 = ok ⟨0#u64, 4#u64⟩ := by
  unfold DeliveryWindow.open
  simp [lift, bind_ok, cast_u64_4]

theorem first_confirmation_preserves_limit :
    DeliveryWindow.confirm ⟨0#u64, 4#u64⟩ 1#u64 4#u32 = ok ⟨1#u64, 4#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_4_2, cast_u64_2, sub_u64_4_1]

theorem half_window_renews_demand :
    DeliveryWindow.confirm ⟨1#u64, 4#u64⟩ 2#u64 4#u32 = ok ⟨2#u64, 6#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_4_2, cast_u64_2, cast_u64_4, sub_u64_4_2, sat_add_4_2]

theorem before_half_no_renewal :
    DeliveryWindow.confirm ⟨1#u64, 20#u64⟩ 9#u64 20#u32 = ok ⟨1#u64, 20#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, cast_u64_20, sub_u64_20_9]

theorem tenth_confirmation_extends_to_thirty :
    DeliveryWindow.confirm ⟨1#u64, 20#u64⟩ 10#u64 20#u32 = ok ⟨10#u64, 30#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, cast_u64_20, sub_u64_20_10, sat_add_20_10]

end TypedDelivery.Proofs
