import TypedDelivery.Generated

/-! Demand and confirmation boundaries of the extracted DeliveryWindow and DeliveryDemand.
Translated from `crates/actor-typed/kernel/specs/impl/typed_delivery_impl.qnt`
(actions `send`, `confirm`, `restart` and `replaced`; invariant `invariant`).
The four-slot examples follow the Quint model and the twenty-slot
examples cover the window used by ReliableDeliverySpec. A replacement
consumer opens its window at the first unconfirmed sequence.

`DeliveryDemand` is the producer side. `send` answers an open request,
`request` is `renews` in the same model and keeps the highest limit from
any consumer, and `acknowledge` is the Ack of `confirm` in
`crates/actor-typed/kernel/specs/impl/typed_delivery_ask_impl.qnt`, which raises the
confirmation and never changes the demand.

`DeliveryArrival.decide` is the choice of `arrive` in
`crates/actor-typed/kernel/specs/impl/typed_delivery_producer_change_impl.qnt` for one message
while no delivery is in flight.

The `flow_` theorems cover `only-flow-control`. They state what
`crates/actor-typed/kernel/specs/interface/typed_delivery_only_flow_control_contract.qnt`
does in `send`, `receiveRequest` and `retry`. `drained_iff` is `drained` of
`crates/actor-typed/kernel/specs/interface/typed_delivery_graceful_stop_contract.qnt`.

The last theorems cover messages in chunks. They state what
`crates/actor-typed/kernel/specs/interface/typed_delivery_chunked_contract.qnt` does:
`chunk_is_group` is `split` (actions `sendOne`, `sendTwo` and `sendThree`),
`send_chunk_asks_after_last` is one chunk of `sendAllowed`, and `collection_iff` and
`collecting_renews_iff_half_window` are `deliver` (action `pass`). -/
namespace TypedDelivery.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain.delivery_window
open fraktor_actor_typed_domain.delivery_arrival fraktor_actor_typed_domain.delivery_demand
open fraktor_actor_typed_domain.delivery_stash fraktor_actor_typed_domain.delivery_chunk
open fraktor_actor_typed_domain.chunk_collection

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

private def expectedArrival (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival :=
  if (associated = false ∨ received.val = 0) ∧ first = true then .Associate
  else if received.val = 0 ∧ first = false then .ResendAll
  else if associated = true ∧ 0 < received.val ∧ registering = false ∧ seq.val = received.val + 1 then .Next
  else if associated = true ∧ 0 < received.val ∧ registering = false ∧ resending = false ∧
      received.val + 1 < seq.val then .Gap
  else if associated = true ∧ 0 < received.val ∧ registering = false ∧ first = true ∧
      ((resending = false ∧ seq.val ≤ received.val) ∨
        (resending = true ∧ seq.val ≠ received.val + 1)) then .RetryRequest
  else .Discard

private theorem arrival_classify (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending =
      ok (expectedArrival received seq first associated registering resending) := by
  unfold DeliveryArrival.decide expectedArrival
  by_cases hr0 : received = 0#u64
  · subst hr0
    cases associated <;> cases first <;> simp
  · have hrv : 0 < received.val := by
      have hne : received.val ≠ 0 := fun h => hr0 (UScalar.eq_of_val_eq (by simpa using h))
      scalar_tac
    have hrv0 : received.val ≠ 0 := by scalar_tac
    cases associated
    · cases first <;> simp [hr0, hrv0]
    · cases registering
      · by_cases hlt : received.val < seq.val
        · obtain ⟨d, hd, hv⟩ := sub_of_lt received seq hlt
          by_cases h1 : d = 1#u64
          · subst h1
            have hseq : seq.val = received.val + 1 := by scalar_tac
            simp [hr0, hrv, hrv0, hd, hseq]
          · have hgt : 1 < d.val := by
              have hne1 : d.val ≠ 1 := fun h => h1 (UScalar.eq_of_val_eq (by simpa using h))
              scalar_tac
            have hseqne : seq.val ≠ received.val + 1 := by scalar_tac
            have hgap : received.val + 1 < seq.val := by scalar_tac
            cases resending <;> cases first <;> simp [hr0, hrv, hrv0, hlt, hd, h1, hgt, hseqne, hgap]
        · have hle : seq.val ≤ received.val := by scalar_tac
          have hseqne : seq.val ≠ received.val + 1 := by scalar_tac
          have hngap : ¬ received.val + 1 < seq.val := by scalar_tac
          cases resending <;> cases first <;> simp [hr0, hrv, hrv0, hlt, hle, hseqne, hngap]
      · simp [hr0, hrv0]

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:111-112, 381-395`):
the consumer associates with the sender on a `first` message when the producer
changed or before any message has been received (`received == 0`), and only then. -/
theorem arrival_associates_iff (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending = ok .Associate ↔
      (associated = false ∨ received.val = 0) ∧ first = true := by
  rw [arrival_classify]
  unfold expectedArrival
  split_ifs <;> simp_all

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:111-112, 396-408`):
a non-`first` message arriving while `received == 0` requests `Resend(0)`,
and no other input produces `ResendAll`. -/
theorem arrival_resends_all_iff (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending = ok .ResendAll ↔
      received.val = 0 ∧ first = false := by
  rw [arrival_classify]
  unfold expectedArrival
  split_ifs <;> simp_all

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:308-311, 450-453`):
the next expected message (`received + 1`) is delivered iff it comes from the
associated producer after initial association (`received > 0`) while not
registering to another producer. -/
theorem arrival_is_next_iff (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending = ok .Next ↔
      associated = true ∧ 0 < received.val ∧ registering = false ∧ seq.val = received.val + 1 := by
  rw [arrival_classify]
  unfold expectedArrival
  split_ifs <;> simp_all ; scalar_tac

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:312-332`):
a sequence gap (`seq > received + 1`) from the associated producer while active
and not registering triggers `Resend(received + 1)`, and only then. -/
theorem arrival_is_gap_iff (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending = ok .Gap ↔
      associated = true ∧ 0 < received.val ∧ registering = false ∧ resending = false ∧
        received.val + 1 < seq.val := by
  rw [arrival_classify]
  unfold expectedArrival
  split_ifs <;> simp_all ; scalar_tac

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:333-339, 454-465`):
a `first` message from the associated producer (after initial association and
while not registering) triggers `retryRequest` when `seq <= received` in active
mode or when `seq != received + 1` in resending mode. -/
theorem arrival_retries_request_iff (received seq : U64) (first associated registering resending : Bool) :
    DeliveryArrival.decide received seq first associated registering resending = ok .RetryRequest ↔
      associated = true ∧ 0 < received.val ∧ registering = false ∧ first = true ∧
        ((resending = false ∧ seq.val ≤ received.val) ∨
          (resending = true ∧ seq.val ≠ received.val + 1)) := by
  rw [arrival_classify]
  unfold expectedArrival
  split_ifs <;> simp_all <;> scalar_tac

/-- Every other arrival is discarded, and `DeliveryArrival.decide` never fails
over the full input domain. -/
theorem arrival_discards_otherwise (received seq : U64) (first associated registering resending : Bool)
    (hAssociate : ¬ ((associated = false ∨ received.val = 0) ∧ first = true))
    (hResendAll : ¬ (received.val = 0 ∧ first = false))
    (hNext : ¬ (associated = true ∧ 0 < received.val ∧ registering = false ∧ seq.val = received.val + 1))
    (hGap : ¬ (associated = true ∧ 0 < received.val ∧ registering = false ∧ resending = false ∧
      received.val + 1 < seq.val))
    (hRetry : ¬ (associated = true ∧ 0 < received.val ∧ registering = false ∧ first = true ∧
      ((resending = false ∧ seq.val ≤ received.val) ∨
        (resending = true ∧ seq.val ≠ received.val + 1)))) :
    DeliveryArrival.decide received seq first associated registering resending = ok .Discard := by
  rw [arrival_classify]
  unfold expectedArrival
  simp [hAssociate, hResendAll, hNext, hGap, hRetry]

private theorem cast_u32_to_u64_val (x : U32) : (UScalar.cast .U64 x : U64).val = x.val := by
  have hb : x.val < 2 ^ 32 := by scalar_tac
  simp only [UScalar.cast_val_eq]
  scalar_tac

private theorem stash_expected_val (held_seq : U64) (stash_len : U32) :
    (core.num.U64.saturating_add
      (core.num.U64.saturating_add held_seq (UScalar.cast .U64 stash_len)) 1#u64).val =
    min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max := by
  rw [saturating_add_val, saturating_add_val, cast_u32_to_u64_val]
  rfl

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:609-612`):
while a delivery is in flight, a message from the same producer whose sequence
is below `expected = held_seq + stash_len + 1` (saturating at `U64.max`) is
classified as `Duplicate`, regardless of whether the stash is full. -/
theorem stash_duplicate_iff (held_seq : U64) (stash_len window_size : U32)
    (seq : U64) (same_producer : Bool) :
    DeliveryStash.decide held_seq stash_len window_size seq same_producer = ok .Duplicate ↔
      same_producer = true ∧
        seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max := by
  unfold DeliveryStash.decide
  have hexp := stash_expected_val held_seq stash_len
  cases same_producer
  · by_cases hfull : window_size.val ≤ stash_len.val <;> simp [lift, bind_ok, hfull]
  · by_cases hdup : seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max
    · simp [lift, bind_ok, hexp, hdup]
    · by_cases hfull : window_size.val ≤ stash_len.val <;> simp [lift, bind_ok, hexp, hdup, hfull]

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:613-619`):
a non-duplicate message arriving while a delivery is in flight is dropped iff
the stash has reached `window_size`. -/
theorem stash_drop_full_iff (held_seq : U64) (stash_len window_size : U32)
    (seq : U64) (same_producer : Bool) :
    DeliveryStash.decide held_seq stash_len window_size seq same_producer = ok .DropFull ↔
      ¬ (same_producer = true ∧
          seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max) ∧
        window_size.val ≤ stash_len.val := by
  unfold DeliveryStash.decide
  have hexp := stash_expected_val held_seq stash_len
  cases same_producer
  · by_cases hfull : window_size.val ≤ stash_len.val <;> simp [lift, bind_ok, hfull]
  · by_cases hdup : seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max
    · simp [lift, bind_ok, hexp, hdup]
    · by_cases hfull : window_size.val ≤ stash_len.val <;> simp [lift, bind_ok, hexp, hdup, hfull]

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:620-627`):
a non-duplicate message arriving while a delivery is in flight is stashed iff
`stash_len < window_size`. -/
theorem stash_queues_iff (held_seq : U64) (stash_len window_size : U32)
    (seq : U64) (same_producer : Bool) :
    DeliveryStash.decide held_seq stash_len window_size seq same_producer = ok .Stash ↔
      ¬ (same_producer = true ∧
          seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max) ∧
        stash_len.val < window_size.val := by
  unfold DeliveryStash.decide
  have hexp := stash_expected_val held_seq stash_len
  cases same_producer
  · by_cases hfull : window_size.val ≤ stash_len.val
    · have hnotlt : ¬ stash_len.val < window_size.val := by scalar_tac
      simp [lift, bind_ok, hfull, hnotlt]
    · have hlt : stash_len.val < window_size.val := by scalar_tac
      simp [lift, bind_ok, hfull, hlt]
  · by_cases hdup : seq.val < min (min (held_seq.val + stash_len.val) U64.max + 1) U64.max
    · simp [lift, bind_ok, hexp, hdup]
    · by_cases hfull : window_size.val ≤ stash_len.val
      · have hnotlt : ¬ stash_len.val < window_size.val := by scalar_tac
        simp [lift, bind_ok, hexp, hdup, hfull, hnotlt]
      · have hlt : stash_len.val < window_size.val := by scalar_tac
        simp [lift, bind_ok, hexp, hdup, hfull, hlt]

/-- Boundary case (`ConsumerController.scala:217`, `ConsumerControllerImpl.scala:613-619`):
a flow-control window of 0 never stashes any message. -/
theorem stash_zero_window_never_stashes (held_seq : U64) (stash_len : U32)
    (seq : U64) (same_producer : Bool) :
    DeliveryStash.decide held_seq stash_len 0#u32 seq same_producer ≠ ok .Stash := by
  intro h
  have hq := (stash_queues_iff held_seq stash_len 0#u32 seq same_producer).mp h
  have hlt := hq.2
  scalar_tac

/-- What Pekko v2.0.0 does with a message in the active state under `only-flow-control`
(`ConsumerControllerImpl.scala:111-112, 310-345, 376`): a changed producer associates without
a first message, a consumer that registers to another producer discards, every later message is
delivered, and a duplicate renews the request only when it is marked as first. -/
private def expectedFlowArrival (received seq : U64) (first associated registering : Bool) :
    DeliveryArrival :=
  if associated = false ∨ received.val = 0 then .Associate
  else if registering = false ∧ received.val < seq.val then .Next
  else if registering = false ∧ seq.val ≤ received.val ∧ first = true then .RetryRequest
  else .Discard

/-- The arrival without resending, for every input. -/
theorem flow_arrival_matches_pekko (received seq : U64) (first associated registering : Bool) :
    DeliveryArrival.decide_without_resend received seq first associated registering =
      ok (expectedFlowArrival received seq first associated registering) := by
  unfold DeliveryArrival.decide_without_resend expectedFlowArrival
  cases associated
  · simp
  · by_cases hr0 : received = 0#u64
    · subst hr0
      simp
    · have hrv0 : received.val ≠ 0 := fun h => hr0 (UScalar.eq_of_val_eq (by simpa using h))
      cases registering
      · by_cases hlt : received.val < seq.val
        · simp [hr0, hrv0, hlt]
        · have hle : seq.val ≤ received.val := by scalar_tac
          cases first <;> simp [hr0, hrv0, hlt, hle]
      · simp [hr0, hrv0]

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:326-336`): `only-flow-control` never asks for a
resend, for any input. -/
theorem flow_arrival_never_resends (received seq : U64) (first associated registering : Bool) :
    DeliveryArrival.decide_without_resend received seq first associated registering ≠ ok .ResendAll ∧
      DeliveryArrival.decide_without_resend received seq first associated registering ≠ ok .Gap := by
  rw [flow_arrival_matches_pekko]
  unfold expectedFlowArrival
  constructor <;> split_ifs <;> simp

private theorem saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  have hb : x.bv.toNat < 2 ^ UScalarTy.U64.numBits := x.bv.isLt
  simp only [UScalar.val, core.num.U64.saturating_sub, UScalar.saturating_sub, BitVec.toNat_ofNat]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:486-491`): the limit of a request that does not
support resending. `sent + 1` is `currentSeqNr`; sums stop at `U64.max`. -/
theorem flow_limit_restarts_after_lost_messages (d : DeliveryDemand) (confirmed through : U64) :
    ∃ l, d.limit_without_resend confirmed through = ok l ∧
      l.val =
        if through.val ≤ min (d.sent.val + 1) U64.max then
          min (min (d.sent.val + 1) U64.max + (through.val - confirmed.val)) U64.max
        else through.val := by
  have hn : (core.num.U64.saturating_add d.sent 1#u64).val = min (d.sent.val + 1) U64.max := by
    rw [saturating_add_val]
    rfl
  unfold DeliveryDemand.limit_without_resend
  by_cases h : through.val ≤ min (d.sent.val + 1) U64.max
  · refine ⟨core.num.U64.saturating_add (core.num.U64.saturating_add d.sent 1#u64)
      (core.num.U64.saturating_sub through confirmed), ?_, ?_⟩
    · simp [lift, UScalar.le_equiv, hn, h]
    · rw [saturating_add_val, saturating_sub_val, hn]
      simp only [h, ↓reduceIte]
  · exact ⟨through, by simp [lift, UScalar.le_equiv, hn, h], by simp only [h, ↓reduceIte]⟩

/-- The producer can always send again after such a request, as long as the sequence numbers are not
used up: the limit is above the last sent message. -/
theorem flow_limit_leaves_room (d : DeliveryDemand) (confirmed through : U64) :
    ∃ l, d.limit_without_resend confirmed through = ok l ∧
      (d.sent.val < l.val ↔ d.sent.val < U64.max) := by
  obtain ⟨l, hl, hv⟩ := flow_limit_restarts_after_lost_messages d confirmed through
  refine ⟨l, hl, ?_⟩
  rw [hv]
  split_ifs <;> scalar_tac

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:594, 703`): a stop takes effect exactly when the
stash is empty and the last received message is confirmed. -/
theorem drained_iff (stash_len : U32) (received confirmed : U64) :
    ∃ b, DeliveryStash.is_drained stash_len received confirmed = ok b ∧
      (b = true ↔ stash_len.val = 0 ∧ received.val = confirmed.val) := by
  unfold DeliveryStash.is_drained
  by_cases h : stash_len = 0#u32
  · subst h
    exact ⟨decide (received = confirmed), by simp, by simp [UScalar.eq_equiv]⟩
  · have hv : stash_len.val ≠ 0 := fun e => h (UScalar.eq_of_val_eq (by simpa using e))
    exact ⟨false, by simp [h], by simp [hv]⟩

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:376-391`): the association requests
`seqNr - 1 + flowControlWindow` with nothing confirmed. Only a message marked as first is
remembered, because only its confirmation is advertised at once (`:565-575`). -/
theorem flow_window_opens_at_message (seq : U64) (size : U32) (first : Bool) :
    ∃ w, DeliveryWindow.open_without_resend seq size first = ok w ∧ w.confirmed.val = 0 ∧
      w.through.val = min (seq.val - 1 + size.val) U64.max ∧
      w.first.val = if first = true then seq.val else 0 := by
  have ht : (core.num.U64.saturating_add (core.num.U64.saturating_sub seq 1#u64)
      (UScalar.cast .U64 size)).val = min (seq.val - 1 + size.val) U64.max := by
    rw [saturating_add_val, saturating_sub_val, cast_u32_to_u64_val]
    rfl
  unfold DeliveryWindow.open_without_resend DeliveryWindow.open_at
  cases first
  · exact ⟨⟨0#u64, core.num.U64.saturating_add (core.num.U64.saturating_sub seq 1#u64) (UScalar.cast .U64 size), 0#u64⟩,
      by simp [lift, bind_ok], rfl, ht, rfl⟩
  · exact ⟨⟨0#u64, core.num.U64.saturating_add (core.num.U64.saturating_sub seq 1#u64) (UScalar.cast .U64 size), seq⟩,
      by simp [lift, bind_ok], rfl, ht, rfl⟩

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:726`): the retried request reaches
`receivedSeqNr + flowControlWindow / 2` and keeps the confirmation, for every window size. -/
theorem flow_retry_requests_half_window (w : DeliveryWindow) (received : U64) (size : U32) :
    ∃ w', w.retry_without_resend received size = ok w' ∧ w'.confirmed = w.confirmed ∧
      w'.first = w.first ∧ w'.through.val = min (received.val + size.val / 2) U64.max := by
  obtain ⟨i, hi, hh⟩ := half_window size
  unfold DeliveryWindow.retry_without_resend
  refine ⟨{ w with through := core.num.U64.saturating_add received (UScalar.cast .U64 i) },
    by simp [hi, lift], rfl, rfl, ?_⟩
  rw [saturating_add_val, hh]

private theorem usize_saturating_sub_val (x y : Usize) :
    (core.num.Usize.saturating_sub x y).val = x.val - y.val := by
  have hb : x.bv.toNat < 2 ^ UScalarTy.Usize.numBits := x.bv.isLt
  simp only [UScalar.val, core.num.Usize.saturating_sub, UScalar.saturating_sub, BitVec.toNat_ofNat]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) hb)

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:358-373`): a chunk begins where it is cut and is the
first one only at offset 0. It is the last one exactly when the rest fits in it, or when the size is
0 and nothing is split (`:352`). Otherwise it has `size` bytes. For every input, also past the end. -/
theorem chunk_cut_for_every_input (len size start : Usize) :
    ∃ c, DeliveryChunk.cut len size start = ok c ∧ c.start = start ∧
      (c.first = true ↔ start.val = 0) ∧
      (c.last = true ↔ size.val = 0 ∨ len.val ≤ start.val + size.val) ∧
      c.end.val = if c.last = true then len.val else start.val + size.val := by
  have hrest := usize_saturating_sub_val len start
  have hz : (start = 0#usize) ↔ start.val = 0 := by simp [UScalar.eq_equiv]
  unfold DeliveryChunk.cut
  by_cases h0 : size = 0#usize
  · subst h0
    exact ⟨⟨start, len, decide (start = 0#usize), true⟩, by simp [lift], rfl, by simp [hz], by simp, by simp⟩
  · have hs0 : size.val ≠ 0 := fun h => h0 (UScalar.eq_of_val_eq (by simpa using h))
    by_cases hr : (core.num.Usize.saturating_sub len start).val ≤ size.val
    · have hle : len.val ≤ start.val + size.val := by scalar_tac
      exact ⟨⟨start, len, decide (start = 0#usize), true⟩, by simp [lift, h0, UScalar.le_equiv, hr], rfl,
        by simp [hz], by simp [hle], by simp⟩
    · have hgt : start.val + size.val < len.val := by scalar_tac
      have hb : start.val + size.val ≤ Usize.max := by scalar_tac
      have hadd := Usize.add_spec (x := start) (y := size) hb
      cases ha : (start + size : Result Usize) with
      | ret e =>
        have he : e.val = start.val + size.val := by simpa [ha] using hadd
        have hnle : ¬ len.val ≤ start.val + size.val := by scalar_tac
        exact ⟨⟨start, e, decide (start = 0#usize), false⟩, by simp [lift, h0, UScalar.le_equiv, hr], rfl,
          by simp [hz], by simp [hs0, hnle], by simp [he]⟩
      | _ => simp [ha] at hadd

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:358-373`): the chunks are the groups of
`bytes.grouped(chunkSize)`. Group `k` has the bytes from `k * size` to the next group or to the end,
and is the last one when `k` is the index of the group with the last byte. So the chunks have every
byte once and in order. -/
theorem chunk_is_group (len size start : Usize) (k : Nat) (hsize : 0 < size.val)
    (hk : start.val = k * size.val) (hlen : start.val < len.val) :
    ∃ c, DeliveryChunk.cut len size start = ok c ∧ c.start.val = k * size.val ∧
      c.end.val = min ((k + 1) * size.val) len.val ∧
      (c.first = true ↔ k = 0) ∧ (c.last = true ↔ k = (len.val - 1) / size.val) := by
  obtain ⟨c, hc, hstart, hfirst, hlast, hend⟩ := chunk_cut_for_every_input len size start
  have hnext : (k + 1) * size.val = start.val + size.val := by rw [hk, Nat.succ_mul]
  have hge : k ≤ (len.val - 1) / size.val := by
    rw [Nat.le_div_iff_mul_le hsize, ← hk]
    exact Nat.le_sub_one_of_lt hlen
  have hin : len.val ≤ start.val + size.val ↔ k = (len.val - 1) / size.val := by
    have hdiv : (len.val - 1) / size.val < k + 1 ↔ len.val - 1 < (k + 1) * size.val :=
      Nat.div_lt_iff_lt_mul hsize
    rw [hnext] at hdiv
    constructor
    · intro h
      exact Nat.le_antisymm hge (Nat.lt_succ_iff.mp (hdiv.mpr (by scalar_tac)))
    · intro h
      have := hdiv.mp (by rw [← h]; exact Nat.lt_succ_self k)
      scalar_tac
  have hsz : size.val ≠ 0 := Nat.ne_of_gt hsize
  refine ⟨c, hc, by rw [hstart, hk], ?_, ?_, ?_⟩
  · rw [hend, hnext]
    by_cases hl : c.last = true
    · have := (hlast.mp hl).resolve_left hsz
      simp only [hl, ↓reduceIte]
      exact (Nat.min_eq_right this).symm
    · have : ¬ len.val ≤ start.val + size.val := fun h => hl (hlast.mpr (.inr h))
      simp only [hl]
      exact (Nat.min_eq_left (Nat.le_of_not_le this)).symm
  · rw [hfirst, hk, Nat.mul_eq_zero]
    simp [hsz]
  · rw [hlast, ← hin]
    simp [hsz]

/-- Pekko v2.0.0 (`ProducerControllerImpl.scala:426-437, 714-733`): a chunk is sent only for an open
request below the limit. The producer is asked for the next message after the last chunk, and only
below the limit; before it the request stays open for the remaining chunks. -/
theorem send_chunk_asks_after_last (d : DeliveryDemand) (last : Bool) :
    ∃ r, d.send_chunk last = ok r ∧
      (r = none ↔ d.requested = false ∨ d.through.val ≤ d.sent.val) ∧
      ∀ d', r = some d' → d'.sent.val = d.sent.val + 1 ∧ d'.through = d.through ∧
        d'.confirmed = d.confirmed ∧
        (d'.requested = true ↔ last = false ∨ d.sent.val + 1 < d.through.val) := by
  unfold DeliveryDemand.send_chunk
  cases hr : d.requested
  · exact ⟨none, by simp [unrequested_message_is_refused d hr], by simp, by simp⟩
  · by_cases hs : d.sent.val < d.through.val
    · obtain ⟨n, hn, hsent, hthrough, hconf, hreq⟩ := send_asks_again_below_the_limit d hr hs
      have hns : ¬ d.through.val ≤ d.sent.val := Nat.not_le_of_lt hs
      cases hq : n.requested
      · refine ⟨some { n with requested := (¬ last) }, by simp [hn, hq], by simp [hns], ?_⟩
        rintro d' h
        obtain rfl := Option.some.inj h
        have hnot : ¬ d.sent.val + 1 < d.through.val := fun h => by simp [hreq.mpr h] at hq
        exact ⟨hsent, hthrough, hconf, by simp [hnot]⟩
      · refine ⟨some n, by simp [hn, hq], by simp [hns], ?_⟩
        rintro d' h
        obtain rfl := Option.some.inj h
        exact ⟨hsent, hthrough, hconf, by simp [hq, hreq.mp hq]⟩
    · have hnot : ¬ d.sent < d.through := hs
      exact ⟨none, by simp [exhausted_has_no_demand d hnot], by simp [Nat.le_of_not_lt hs], by simp⟩

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:508-526`): while chunks are collected, demand is
renewed exactly when half a window remains after the received chunk. The limit rises by that half,
and nothing is confirmed. For every window size, with sums that stop at `U64.max`. -/
theorem collecting_renews_iff_half_window (w : DeliveryWindow) (seq : U64) (size : U32) :
    ∃ r, w.collect seq size = ok r ∧
      (r.isSome = true ↔ seq.val + size.val / 2 = w.through.val) ∧
      ∀ w', r = some w' → w'.confirmed = w.confirmed ∧ w'.first = w.first ∧
        w'.through.val = min (w.through.val + size.val / 2) U64.max := by
  obtain ⟨i, hi, hh⟩ := half_window size
  unfold DeliveryWindow.collect
  by_cases hle : seq.val ≤ w.through.val
  · obtain ⟨d, hd, hv⟩ := sub_of_le seq w.through hle
    by_cases heq : d = UScalar.cast .U64 i
    · have hval : d.val = size.val / 2 := by rw [heq, hh]
      refine ⟨some { w with through := core.num.U64.saturating_add w.through (UScalar.cast .U64 i) },
        by simp [hi, lift, UScalar.le_equiv, hle, hd, heq], ?_, ?_⟩
      · simp only [Option.isSome_some, true_iff]
        rw [← hval, hv]
        exact Nat.add_sub_cancel' hle
      · rintro w' h
        obtain rfl := Option.some.inj h
        exact ⟨rfl, rfl, by rw [saturating_add_val, hh]⟩
    · have hne : d.val ≠ size.val / 2 := fun h => heq (UScalar.eq_of_val_eq (by rw [h, hh]))
      refine ⟨none, by simp [hi, lift, UScalar.le_equiv, hle, hd, heq], ?_, by simp⟩
      simp only [Option.isSome_none, Bool.false_eq_true, false_iff]
      intro h
      exact hne (by rw [hv, ← h, Nat.add_sub_cancel_left])
  · refine ⟨none, by simp [hi, lift, UScalar.le_equiv, hle], ?_, by simp⟩
    simp only [Option.isSome_none, Bool.false_eq_true, false_iff]
    intro h
    exact hle (by rw [← h]; exact Nat.le_add_right _ _)

/-- Pekko v2.0.0 (`ConsumerControllerImpl.scala:499-506`): the message is complete exactly with its
last chunk, and the chunks that arrived earlier belong to it exactly when this chunk is not the
first one. -/
theorem collection_iff (first last : Bool) :
    ∃ c, ChunkCollection.decide first last = ok c ∧
      ((c = .Complete ∨ c = .Whole) ↔ last = true) ∧
      ((c = .Append ∨ c = .Complete) ↔ first = false) := by
  unfold ChunkCollection.decide
  cases first <;> cases last <;> simp

end TypedDelivery.Proofs
