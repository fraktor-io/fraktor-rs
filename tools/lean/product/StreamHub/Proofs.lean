/-
Proofs about `fraktor-stream-kernel-domain::hub` (#2471) against the Quint specification
`crates/stream/kernel/specs/hub.qnt`. `Accounted d unread` is the invariant `mergeDemandAccounted`
for one producer with `unread` elements in the hub.

| Theorem | Quint invariant / action / operator |
|---|---|
| `threshold_is_half_rounded_up` | `mergeDemandThreshold` |
| `empty_buffer_is_rejected` | `Hub.scala:194`, outside the model (`MERGE_PER_PRODUCER` is positive) |
| `new_demand_is_accounted` | `initStartingAfter`, `mergeDemandAccounted` |
| `take_one_is_accounted` | `mergeProducerPush0` / `mergeProducerPush1`, `mergeDemandAccounted` |
| `take_one_refuses_only_without_demand` | `mergeProducerPushRefused0` |
| `on_read_is_accounted` | `mergeConsumerPull` (`demandAfterRead`, `untilAfterRead`), `mergeDemandAccounted` |
| `on_read_returns_demand_in_batches` | `mergeConsumerPull` (`demandAfterRead`, `untilAfterRead`) |
| `unread_never_exceeds_the_buffer` | `mergeProducerBufferBounded` |
| `demand_is_left_once_all_is_read` | `mergeDemandAccounted` (a producer never waits on an empty hub) |
-/
import StreamHub.Types
import StreamHub.Funs

namespace StreamHub.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev Demand := hub.producer_demand.ProducerDemand

/-- Half of a buffer, rounded up. -/
def half (size : Nat) : Nat := size / 2 + size % 2

/-- Every place of the buffer holds an unread element, is free to use, or waits for the next signal. -/
def Accounted (d : Demand) (unread : Nat) : Prop :=
  0 < d.buffer_size.val ∧
  1 ≤ d.until_next_signal.val ∧ d.until_next_signal.val ≤ half d.buffer_size.val ∧
  d.remaining.val + unread + (half d.buffer_size.val - d.until_next_signal.val) = d.buffer_size.val

theorem threshold_is_half_rounded_up (size : Usize) (h : 0 < size.val) :
    hub.producer_demand.ProducerDemand.threshold size ⦃ t =>
      t.val = half size.val ∧ 1 ≤ t.val ∧ t.val ≤ size.val ⦄ := by
  unfold hub.producer_demand.ProducerDemand.threshold half
  step as ⟨ i, hi ⟩
  step as ⟨ i1, hi1 ⟩
  step as ⟨ i2, hi2 ⟩
  scalar_tac

theorem empty_buffer_is_rejected :
    hub.producer_demand.ProducerDemand.new 0#usize = ok none := by
  unfold hub.producer_demand.ProducerDemand.new
  simp

theorem new_demand_is_accounted (size : Usize) (h : 0 < size.val) :
    hub.producer_demand.ProducerDemand.new size ⦃ r =>
      ∃ d, r = some d ∧ d.buffer_size = size ∧ d.remaining = size ∧ Accounted d 0 ⦄ := by
  unfold hub.producer_demand.ProducerDemand.new
  have hne : ¬ size = 0#usize := by scalar_tac
  simp only [hne, ite_false]
  step with threshold_is_half_rounded_up as ⟨ t, ht, h1, h2 ⟩
  refine ⟨_, rfl, rfl, rfl, h, h1, ?_, ?_⟩ <;> simp only [ht] <;> scalar_tac

theorem take_one_is_accounted (d : Demand) (unread : Nat) (h : Accounted d unread) :
    hub.producer_demand.ProducerDemand.take_one d ⦃ r =>
      ∀ d', r = some d' → d'.buffer_size = d.buffer_size ∧ Accounted d' (unread + 1) ⦄ := by
  obtain ⟨h0, h1, h2, h3⟩ := h
  unfold hub.producer_demand.ProducerDemand.take_one
  split
  · simp [WP.spec_ok]
  · step as ⟨ i, hi ⟩
    intro d' hd'
    cases hd'
    refine ⟨rfl, h0, h1, h2, ?_⟩
    simp only
    scalar_tac

theorem take_one_refuses_only_without_demand (d : Demand) :
    hub.producer_demand.ProducerDemand.take_one d ⦃ r => r = none ↔ d.remaining.val = 0 ⦄ := by
  unfold hub.producer_demand.ProducerDemand.take_one
  split
  · simp_all [WP.spec_ok]
  · step as ⟨ i, hi ⟩
    scalar_tac

/- Also shows that the addition never overflows: the new demand fits into the buffer. -/
theorem on_read_is_accounted (d : Demand) (unread : Nat) (h : Accounted d (unread + 1)) :
    hub.producer_demand.ProducerDemand.on_read d ⦃ d' =>
      d'.buffer_size = d.buffer_size ∧ Accounted d' unread ⦄ := by
  obtain ⟨h0, h1, h2, h3⟩ := h
  unfold hub.producer_demand.ProducerDemand.on_read
  split
  · step as ⟨ i, hi ⟩
    refine ⟨h0, ?_, ?_, ?_⟩ <;> simp only <;> scalar_tac
  · step with threshold_is_half_rounded_up as ⟨ t, ht, ht1, ht2 ⟩
    step as ⟨ i, hi ⟩
    refine ⟨h0, ?_, ?_, ?_⟩ <;> simp only <;> scalar_tac

/- The demand comes back in batches of half the buffer, never one by one. -/
theorem on_read_returns_demand_in_batches (d : Demand) (unread : Nat) (h : Accounted d (unread + 1)) :
    hub.producer_demand.ProducerDemand.on_read d ⦃ d' =>
      (1 < d.until_next_signal.val →
        d'.remaining = d.remaining ∧ d'.until_next_signal.val + 1 = d.until_next_signal.val) ∧
      (d.until_next_signal.val = 1 →
        d'.remaining.val = d.remaining.val + half d.buffer_size.val ∧
        d'.until_next_signal.val = half d.buffer_size.val) ⦄ := by
  obtain ⟨h0, h1, h2, h3⟩ := h
  unfold hub.producer_demand.ProducerDemand.on_read
  split
  · step as ⟨ i, hi ⟩
    scalar_tac
  · step with threshold_is_half_rounded_up as ⟨ t, ht, ht1, ht2 ⟩
    step as ⟨ i, hi ⟩
    scalar_tac

theorem unread_never_exceeds_the_buffer (d : Demand) (unread : Nat) (h : Accounted d unread) :
    unread ≤ d.buffer_size.val := by
  obtain ⟨_, _, _, h3⟩ := h
  scalar_tac

theorem demand_is_left_once_all_is_read (d : Demand) (h : Accounted d 0) : 0 < d.remaining.val := by
  obtain ⟨h0, h1, h2, h3⟩ := h
  unfold half at h2 h3
  scalar_tac

end StreamHub.Proofs
