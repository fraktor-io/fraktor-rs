import TypedDelivery.Generated

/-! Demand and confirmation boundaries of the extracted DeliveryWindow and DeliveryDemand.
Translated from `crates/actor/typed/specs/impl/typed_delivery_impl.qnt`
(actions `send`, `confirm`, `restart` and `replaced`; invariant `invariant`).
The four-slot examples follow the Quint model and the twenty-slot
examples cover the window used by ReliableDeliverySpec. A replacement
consumer opens its window at the first unconfirmed sequence.

`DeliveryDemand` is the producer side. `send` answers an open request,
`request` is `renews` in the same model and keeps the highest limit from
any consumer, and `acknowledge` is the Ack of `confirm` in
`crates/actor/typed/specs/impl/typed_delivery_ask_impl.qnt`, which raises the
confirmation and never changes the demand.

`DeliveryArrival.decide` is the choice of `arrive` in
`crates/actor/typed/specs/impl/typed_delivery_producer_change_impl.qnt` for one message
while no delivery is in flight. -/
namespace TypedDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain.delivery_window
open fraktor_actor_typed_domain.delivery_arrival fraktor_actor_typed_domain.delivery_demand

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
  simp [lift, bind_ok, div_u32_4_2, cast_u64_2, sub_u64_4_2, sat_add_4_2]

theorem before_half_no_renewal :
    DeliveryWindow.confirm ⟨1#u64, 20#u64, 1#u64⟩ 9#u64 20#u32 = ok ⟨1#u64, 20#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, sub_u64_20_9]

theorem tenth_confirmation_extends_to_thirty :
    DeliveryWindow.confirm ⟨1#u64, 20#u64, 1#u64⟩ 10#u64 20#u32 = ok ⟨10#u64, 30#u64, 1#u64⟩ := by
  unfold DeliveryWindow.confirm
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, sub_u64_20_10, sat_add_20_10]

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
  simp [lift, bind_ok, div_u32_20_2, cast_u64_10, sub_u64_60_50, sat_add_60_10]

private theorem half_window (size : U32) :
    ∃ i, (size / 2#u32 : Result U32) = ok i ∧ (UScalar.cast .U64 i).val = size.val / 2 := by
  obtain ⟨i, hi, hv⟩ := UScalar.div_spec (x := size) (y := 2#u32) (by decide)
  refine ⟨i, hi, ?_⟩
  have h : i.val = size.val / 2 := by simpa using hv
  have hb : i.val < 2 ^ 32 := by scalar_tac
  simp only [UScalar.cast_val_eq, h] at *
  scalar_tac

private theorem sub_of_le (seq through : U64) (h : seq.val ≤ through.val) :
    ∃ d, (through - seq : Result U64) = ok d ∧ d.val = through.val - seq.val := by
  have hnot : ¬ through.val < seq.val := by scalar_tac
  refine ⟨⟨BitVec.ofNat _ (through.val - seq.val)⟩, ?_, ?_⟩
  · change UScalar.sub through seq = _
    unfold UScalar.sub
    simp only [hnot, ↓reduceIte]
  · have hb : through.val < 2 ^ UScalarTy.U64.numBits := through.bv.isLt
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)

private theorem saturating_add_val (x y : U64) :
    (core.num.U64.saturating_add x y).val = min (x.val + y.val) U64.max := by
  have hm : UScalar.max UScalarTy.U64 = U64.max := by simp [U64.max_eq]
  have hb : U64.max < 2 ^ 64 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm, Nat.min_comm]
  apply Nat.mod_eq_of_lt
  exact Nat.lt_of_le_of_lt (Nat.min_le_right _ _) hb

/-- For every window size, the limit grows by half of the window, rounded down, exactly when
that many messages are left after the confirmed one. The first message never raises it. -/
theorem confirmation_raises_limit_by_half (w : DeliveryWindow) (seq : U64) (size : U32) :
    ∃ w', w.confirm seq size = ok w' ∧ w'.first = w.first ∧
      w'.through.val =
        if seq ≠ w.first ∧ seq.val ≤ w.through.val ∧ w.through.val - seq.val = size.val / 2 then
          min (w.through.val + size.val / 2) U64.max
        else w.through.val := by
  obtain ⟨i, hi, hh⟩ := half_window size
  unfold DeliveryWindow.confirm
  by_cases hs : seq.val ≤ w.through.val
  · obtain ⟨d, hd, hv⟩ := sub_of_le seq w.through hs
    by_cases hf : seq = w.first
    · subst hf
      simp [hi, lift, hs]
    · by_cases hl : d = UScalar.cast .U64 i
      · have hlv : w.through.val - seq.val = size.val / 2 := by rw [← hv, hl, hh]
        simp [hi, lift, hs, hf, hd, hl, hlv, saturating_add_val, hh]
      · have hlv : ¬ w.through.val - seq.val = size.val / 2 := by
          intro he; exact hl (UScalar.eq_of_val_eq (by rw [hv, he, hh]))
        simp [hi, lift, hs, hf, hd, hl, hlv]
  · by_cases hf : seq = w.first
    · subst hf
      simp [hi, lift, hs]
    · simp [hi, lift, hs, hf]

/-- Half of a window of 1 is 0, so its limit never grows. -/
theorem window_of_one_keeps_limit (w : DeliveryWindow) (seq : U64) :
    ∃ w', w.confirm seq 1#u32 = ok w' ∧ w'.through = w.through := by
  obtain ⟨w', h, _, ht⟩ := confirmation_raises_limit_by_half w seq 1#u32
  refine ⟨w', h, UScalar.eq_of_val_eq ?_⟩
  rw [ht]
  split <;> scalar_tac

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:102-108`):
`Request` is valid if and only if `confirmedSeqNr <= requestUpToSeqNr`. -/
theorem request_valid_iff_confirmed_le_through (w : DeliveryWindow) :
    ∃ b, w.is_request_valid = ok b ∧ (b = true ↔ w.confirmed.val ≤ w.through.val) := by
  unfold DeliveryWindow.is_request_valid
  refine ⟨w.confirmed <= w.through, rfl, ?_⟩
  simp [UScalar.le_equiv]

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:565-584`, `ProducerControllerImpl.scala:102-108`):
for every window, sequence number, and window size (including 0), confirmation sets `confirmed`
to `seq` on the first message or at the half-window boundary and leaves it unchanged otherwise,
and request validity holds iff the resulting `confirmed <= through`. -/
theorem confirmation_sets_confirmed_and_validity (w : DeliveryWindow) (seq : U64) (size : U32) :
    ∃ w' valid, w.confirm seq size = ok w' ∧
      w'.confirmed =
        (if seq = w.first ∨ (seq.val ≤ w.through.val ∧ w.through.val - seq.val = size.val / 2) then
          seq
        else w.confirmed) ∧
      w'.is_request_valid = ok valid ∧
      (valid = true ↔ w'.confirmed.val ≤ w'.through.val) := by
  have hconfirm :
      ∃ w', w.confirm seq size = ok w' ∧
        w'.confirmed =
          (if seq = w.first ∨ (seq.val ≤ w.through.val ∧ w.through.val - seq.val = size.val / 2) then
            seq
          else w.confirmed) := by
    obtain ⟨i, hi, hh⟩ := half_window size
    unfold DeliveryWindow.confirm
    by_cases hf : seq = w.first
    · subst hf
      exact ⟨{ w with confirmed := w.first }, by simp [hi, lift], by simp⟩
    · by_cases hs : seq.val ≤ w.through.val
      · obtain ⟨d, hd, hv⟩ := sub_of_le seq w.through hs
        by_cases hl : d = UScalar.cast .U64 i
        · have hlv : w.through.val - seq.val = size.val / 2 := by rw [← hv, hl, hh]
          exact ⟨{ w with confirmed := seq, through := core.num.U64.saturating_add w.through (UScalar.cast .U64 i) },
            by simp [hi, lift, hf, hs, hd, hl], by simp [hf, hs, hlv]⟩
        · have hlv : ¬ w.through.val - seq.val = size.val / 2 := by
            intro he; exact hl (UScalar.eq_of_val_eq (by rw [hv, he, hh]))
          exact ⟨w, by simp [hi, lift, hf, hs, hd, hl], by simp [hf, hs, hlv]⟩
      · exact ⟨w, by simp [hi, lift, hf, hs], by simp [hf, hs]⟩
  obtain ⟨w', hok, hconf⟩ := hconfirm
  obtain ⟨valid, hv, hiff⟩ := request_valid_iff_confirmed_le_through w'
  exact ⟨w', valid, hok, hconf, hv, hiff⟩

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:565-574`, `ProducerControllerImpl.scala:102-108`):
over the full `U64` domain (including `first = 0`), opening with a flow-control window of 0 sets
`through = first - 1` (saturating at 0) and confirming `first` sets `confirmed = first`;
the resulting request is valid if and only if `first = 0`, so every positive sequence number
fails the `confirmedSeqNr <= requestUpToSeqNr` check. -/
theorem window_of_zero_first_confirm_validity (first : U64) :
    ∃ w0 w1 valid,
      DeliveryWindow.open_at first 0#u32 = ok w0 ∧
      w0.confirm first 0#u32 = ok w1 ∧
      w1.confirmed = first ∧
      w1.through.val = first.val - 1 ∧
      w1.is_request_valid = ok valid ∧
      (valid = true ↔ first.val = 0) := by
  have hsub : (core.num.U64.saturating_sub first 1#u64).val = first.val - 1 := by
    have hb : first.bv.toNat < 2 ^ UScalarTy.U64.numBits := first.bv.isLt
    simp only [UScalar.val, core.num.U64.saturating_sub, UScalar.saturating_sub, BitVec.toNat_ofNat]
    have h1 : (1#u64 : U64).bv.toNat = 1 := by decide
    rw [h1]
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)
  have hcast0 : (UScalar.cast .U64 0#u32 : U64).val = 0 := by decide
  have hadd0 : (core.num.U64.saturating_add (core.num.U64.saturating_sub first 1#u64) (UScalar.cast .U64 0#u32)).val = first.val - 1 := by
    rw [saturating_add_val, hsub, hcast0]
    scalar_tac
  let w0 : DeliveryWindow :=
    ⟨0#u64, core.num.U64.saturating_add (core.num.U64.saturating_sub first 1#u64) (UScalar.cast .U64 0#u32), first⟩
  let w1 : DeliveryWindow := { w0 with confirmed := first }
  obtain ⟨valid, hv, hiff⟩ := request_valid_iff_confirmed_le_through w1
  refine ⟨w0, w1, valid, ?_, ?_, rfl, hadd0, hv, ?_⟩
  · unfold DeliveryWindow.open_at
    simp [w0, lift, bind_ok]
  · obtain ⟨i, hi, _⟩ := half_window 0#u32
    unfold DeliveryWindow.confirm
    simp [w0, w1, hi, lift]
  · rw [hiff]
    change first.val ≤ (core.num.U64.saturating_add (core.num.U64.saturating_sub first 1#u64) (UScalar.cast .U64 0#u32)).val ↔ first.val = 0
    rw [hadd0]
    constructor <;> intro h <;> scalar_tac

private theorem add_of_le (x y : U64) (h : x.val + y.val ≤ U64.max) :
    ∃ s, (x + y : Result U64) = ok s ∧ s.val = x.val + y.val := by
  have hs := U64.add_spec (x := x) (y := y) h
  cases hr : (x + y : Result U64) with
  | ret s => exact ⟨s, rfl, by simpa [hr] using hs⟩
  | _ => simp [hr] at hs

private theorem sub_of_lt (received seq : U64) (h : received.val < seq.val) :
    ∃ d, (seq - received : Result U64) = ok d ∧ d.val = seq.val - received.val := by
  have hnot : ¬ seq.val < received.val := by scalar_tac
  refine ⟨⟨BitVec.ofNat _ (seq.val - received.val)⟩, ?_, ?_⟩
  · change UScalar.sub seq received = _
    unfold UScalar.sub
    simp only [hnot, ↓reduceIte]
  · have hb : seq.val < 2 ^ UScalarTy.U64.numBits := seq.bv.isLt
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)

theorem unrequested_message_is_refused (d : DeliveryDemand)
    (h : d.requested = false) : d.send = ok none := by
  unfold DeliveryDemand.send
  simp [h]

theorem exhausted_has_no_demand (d : DeliveryDemand) (h : ¬ d.sent < d.through) :
    d.send = ok none := by
  unfold DeliveryDemand.send
  simp [h]

/-- One message answers the open request, and the next request is open while the limit is
not reached. -/
theorem send_asks_again_below_the_limit (d : DeliveryDemand)
    (hr : d.requested = true) (hs : d.sent.val < d.through.val) :
    ∃ d', d.send = ok (some d') ∧ d'.sent.val = d.sent.val + 1 ∧ d'.through = d.through ∧
      d'.confirmed = d.confirmed ∧ (d'.requested = true ↔ d.sent.val + 1 < d.through.val) := by
  have hb : d.sent.val + 1 ≤ U64.max := by scalar_tac
  obtain ⟨n, hn, hv⟩ := add_of_le d.sent 1#u64 hb
  have hlt : d.sent < d.through := hs
  unfold DeliveryDemand.send
  refine ⟨{ d with sent := n, requested := decide (n < d.through) }, ?_, ?_, rfl, rfl, ?_⟩
  · simp [hr, hlt, hn]
  · simpa using hv
  · have : (n < d.through) ↔ n.val < d.through.val := Iff.rfl
    simp [this, hv]

theorem acknowledgement_confirms_highest (d : DeliveryDemand) (seq : U64) :
    ∃ d', d.acknowledge seq = ok d' ∧ d'.confirmed.val = max d.confirmed.val seq.val := by
  unfold DeliveryDemand.acknowledge
  by_cases h : d.confirmed < seq
  · have hv : d.confirmed.val ≤ seq.val := by scalar_tac
    simp [h, Nat.max_eq_right hv]
  · have hv : seq.val ≤ d.confirmed.val := by scalar_tac
    simp [h, Nat.max_eq_left hv]

theorem acknowledgement_keeps_demand (d : DeliveryDemand) (seq : U64) :
    ∃ d', d.acknowledge seq = ok d' ∧ d'.sent = d.sent ∧ d'.through = d.through ∧
      d'.requested = d.requested := by
  unfold DeliveryDemand.acknowledge
  by_cases h : d.confirmed < seq <;> simp [h]

/-- A request keeps the highest limit and the highest confirmation, and never closes an open
request. It opens one when the limit rises and leaves room for more than the next message. -/
theorem request_opens_iff_room_for_two (d : DeliveryDemand) (seq through : U64) :
    ∃ d', d.request seq through = ok d' ∧ d'.sent = d.sent ∧
      d'.through.val = max d.through.val through.val ∧
      d'.confirmed.val = max d.confirmed.val seq.val ∧
      (d'.requested = true ↔ d.requested = true ∨
        (d.through.val < through.val ∧ d.sent.val + 1 < through.val)) := by
  obtain ⟨a, ha, hc⟩ := acknowledgement_confirms_highest d seq
  obtain ⟨a', ha', hs, ht, hr⟩ := acknowledgement_keeps_demand d seq
  obtain rfl : a = a' := by simpa [ha] using ha'
  unfold DeliveryDemand.request
  by_cases hup : d.through.val < through.val
  · have hmax : max d.through.val through.val = through.val := by scalar_tac
    cases hq : d.requested
    · by_cases hl : d.sent.val < through.val
      · obtain ⟨n, hn, hv⟩ := sub_of_lt d.sent through hl
        simp [ha, hup, hl, hn, hs, hc, hmax]
        scalar_tac
      · simp [ha, hup, hl, hs, hc, hmax]
        scalar_tac
    · simp [ha, hup, hs, hc, hmax]
  · have hmax : max d.through.val through.val = d.through.val := by scalar_tac
    simp [ha, hup, hs, ht, hr, hc, hmax]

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
