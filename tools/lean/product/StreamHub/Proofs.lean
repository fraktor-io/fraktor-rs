/-
Proofs about `fraktor-stream-kernel-domain::hub` (#2470, #2471, #2556). The producers of a MergeHub follow
`crates/stream/kernel/specs/impl/merge_hub_internals_impl.qnt`, and the PartitionHub follows
`crates/stream/kernel/specs/impl/partition_hub_impl.qnt`. `Accounted size s d coming unread` is the invariant
`demandIsAccounted` for one producer with a buffer of `size` elements: `s` is the count of the hub, `d`
the demand of the producer, `coming` the demand on its way to it, and `unread` its elements in the queue.

| Theorem | Quint invariant / action / operator |
|---|---|
| `threshold_is_half_rounded_up` | `portionsOfHalfTheBufferTest` |
| `empty_buffer_is_rejected` | `Hub.scala:194`, outside the model (`perProducer` is positive) |
| `new_demand_is_accounted` | `joinOf`, `demandIsAccounted` |
| `take_one_is_accounted` | `giveOf`, `pullWithDemand`, `demandIsAccounted` |
| `take_one_refuses_only_without_demand` | `pullWithDemand` |
| `on_element_is_accounted` | `handOn`, `demandIsAccounted` |
| `demand_goes_out_in_portions` | `handOn` |
| `add_is_accounted` | `producerTakes`, `demandIsAccounted` |
| `unread_never_exceeds_the_buffer` | `producerBufferKept` |
| `demand_is_left_once_all_is_read` | `demandIsAccounted` (a producer never waits on an empty queue) |
| `partition_hub_needs_a_buffer` | `Hub.scala:1282`, outside the model (`buffer` is positive) |
| `new_intake_has_not_started` | `opened` |
| `start_counts_every_registration` | `hubTakes` (`RegistrationPending`) |
| `the_hub_asks_at_once_only_if_it_waits_for_nobody` | `hubStarts` |
| `the_partitioner_chooses_only_with_consumers_after_the_start` | `canRoute` |
| `there_is_room_below_the_buffer_size` | `hubIsFull`, `givesFor` |
| `the_hub_goes_on_only_with_room_after_the_start` | `tryPull`, `staysInTheBuffer` |
| `the_hub_hears_of_half_a_buffer` | `serveOnce` (`TryPull`) |
| `half_a_buffer_lies_between_empty_and_full` | `hubHearsOfHalfABufferTest` |
-/
import StreamHub.Types
import StreamHub.Funs

namespace StreamHub.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev Signal := hub.demand_signal.DemandSignal
abbrev Demand := hub.producer_demand.ProducerDemand

/-- Half of a buffer, rounded up. -/
def half (size : Nat) : Nat := size / 2 + size % 2

/-- The demand that the hub sends after an element. -/
def sent : Option Usize → Nat
  | none => 0
  | some more => more.val

/-- Every place of the buffer is free to use, on its way back, holds an unread element, or waits for the
next signal. -/
def Accounted (size : Usize) (s : Signal) (d : Demand) (coming unread : Nat) : Prop :=
  0 < size.val ∧ s.threshold.val = half size.val ∧
  1 ≤ s.until_next.val ∧ s.until_next.val ≤ half size.val ∧
  d.remaining.val + coming + unread + (half size.val - s.until_next.val) = size.val

theorem threshold_is_half_rounded_up (size : Usize) (h : 0 < size.val) :
    hub.demand_signal.DemandSignal.threshold_of size ⦃ t =>
      t.val = half size.val ∧ 1 ≤ t.val ∧ t.val ≤ size.val ⦄ := by
  unfold hub.demand_signal.DemandSignal.threshold_of half
  step as ⟨ i, hi ⟩
  step as ⟨ i1, hi1 ⟩
  step as ⟨ i2, hi2 ⟩
  scalar_tac

theorem empty_buffer_is_rejected :
    hub.demand_signal.DemandSignal.new 0#usize = ok none := by
  unfold hub.demand_signal.DemandSignal.new
  simp

theorem new_demand_is_accounted (size : Usize) (h : 0 < size.val) (d : Demand)
    (hd : hub.producer_demand.ProducerDemand.new size = ok d) :
    hub.demand_signal.DemandSignal.new size ⦃ r =>
      ∃ s, r = some s ∧ Accounted size s d 0 0 ⦄ := by
  unfold hub.producer_demand.ProducerDemand.new at hd
  simp only [Result.ok.injEq] at hd
  subst hd
  unfold hub.demand_signal.DemandSignal.new
  have hne : ¬ size = 0#usize := by scalar_tac
  simp only [hne, ite_false]
  step with threshold_is_half_rounded_up as ⟨ t, ht, h1, h2 ⟩
  refine ⟨_, rfl, h, ht, h1, ?_, ?_⟩ <;> simp only [ht] <;> scalar_tac

theorem take_one_is_accounted (size : Usize) (s : Signal) (d : Demand) (coming unread : Nat)
    (h : Accounted size s d coming unread) :
    hub.producer_demand.ProducerDemand.take_one d ⦃ r =>
      ∀ d', r = some d' → Accounted size s d' coming (unread + 1) ⦄ := by
  obtain ⟨h0, ht, h1, h2, h3⟩ := h
  unfold hub.producer_demand.ProducerDemand.take_one
  split
  · simp [WP.spec_ok]
  · step as ⟨ i, hi ⟩
    intro d' hd'
    cases hd'
    refine ⟨h0, ht, h1, h2, ?_⟩
    simp only
    scalar_tac

theorem take_one_refuses_only_without_demand (d : Demand) :
    hub.producer_demand.ProducerDemand.take_one d ⦃ r => r = none ↔ d.remaining.val = 0 ⦄ := by
  unfold hub.producer_demand.ProducerDemand.take_one
  split
  · simp_all [WP.spec_ok]
  · step as ⟨ i, hi ⟩
    scalar_tac

theorem on_element_is_accounted (size : Usize) (s : Signal) (d : Demand) (coming unread : Nat)
    (h : Accounted size s d coming (unread + 1)) :
    hub.demand_signal.DemandSignal.on_element s ⦃ r =>
      Accounted size r.1 d (coming + sent r.2) unread ⦄ := by
  obtain ⟨h0, ht, h1, h2, h3⟩ := h
  unfold hub.demand_signal.DemandSignal.on_element
  split
  · step as ⟨ i, hi ⟩
    refine ⟨h0, ht, by scalar_tac, by scalar_tac, by simp only [sent]; scalar_tac⟩
  · simp only [WP.spec_ok]
    refine ⟨h0, ht, by scalar_tac, by scalar_tac, by simp only [sent]; scalar_tac⟩

/- The demand goes out in portions of half the buffer, never one by one. -/
theorem demand_goes_out_in_portions (size : Usize) (s : Signal) (d : Demand) (coming unread : Nat)
    (h : Accounted size s d coming unread) :
    hub.demand_signal.DemandSignal.on_element s ⦃ r =>
      (1 < s.until_next.val → sent r.2 = 0 ∧ r.1.until_next.val + 1 = s.until_next.val) ∧
      (s.until_next.val = 1 → sent r.2 = half size.val ∧ r.1.until_next.val = half size.val) ⦄ := by
  obtain ⟨_, ht, h1, _, _⟩ := h
  unfold hub.demand_signal.DemandSignal.on_element
  split
  · step as ⟨ i, hi ⟩
    simp only [sent]
    scalar_tac
  · simp only [WP.spec_ok, sent]
    scalar_tac

/- Also shows that the addition never overflows: the new demand fits into the buffer. -/
theorem add_is_accounted (size : Usize) (s : Signal) (d : Demand) (more : Usize) (coming unread : Nat)
    (h : Accounted size s d (coming + more.val) unread) :
    hub.producer_demand.ProducerDemand.add d more ⦃ d' => Accounted size s d' coming unread ⦄ := by
  obtain ⟨h0, ht, h1, h2, h3⟩ := h
  unfold hub.producer_demand.ProducerDemand.add
  step as ⟨ i, hi ⟩
  refine ⟨h0, ht, h1, h2, ?_⟩
  simp only
  scalar_tac

theorem unread_never_exceeds_the_buffer (size : Usize) (s : Signal) (d : Demand) (coming unread : Nat)
    (h : Accounted size s d coming unread) : unread ≤ size.val := by
  obtain ⟨_, _, _, _, h3⟩ := h
  scalar_tac

theorem demand_is_left_once_all_is_read (size : Usize) (s : Signal) (d : Demand)
    (h : Accounted size s d 0 0) : 0 < d.remaining.val := by
  obtain ⟨h0, _, h1, h2, h3⟩ := h
  unfold half at h2 h3
  scalar_tac

abbrev Intake := hub.partition_intake.PartitionIntake

theorem partition_hub_needs_a_buffer (startAfter : Usize) :
    hub.partition_intake.PartitionIntake.new startAfter 0#usize = ok none := by
  unfold hub.partition_intake.PartitionIntake.new
  simp

theorem new_intake_has_not_started (startAfter size : Usize) (h : 0 < size.val) :
    hub.partition_intake.PartitionIntake.new startAfter size =
      ok (some { start_after := startAfter, buffer_size := size, initialized := false }) := by
  unfold hub.partition_intake.PartitionIntake.new
  have hne : ¬ size = 0#usize := by scalar_tac
  simp [hne]

/- A hub that has started never goes back, also when consumers leave. -/
theorem start_counts_every_registration (d : Intake) (attached : Usize) :
    hub.partition_intake.PartitionIntake.on_registrations d attached ⦃ d' =>
      (d'.initialized = true ↔ d.initialized = true ∨ d.start_after.val ≤ attached.val) ∧
      d'.start_after = d.start_after ∧ d'.buffer_size = d.buffer_size ⦄ := by
  unfold hub.partition_intake.PartitionIntake.on_registrations
  have hge : attached ≥ d.start_after ↔ d.start_after.val ≤ attached.val := by
    constructor <;> intro h <;> scalar_tac
  cases h : d.initialized <;> simp [WP.spec_ok, h, hge]

theorem the_hub_asks_at_once_only_if_it_waits_for_nobody (d : Intake) :
    hub.partition_intake.PartitionIntake.asks_at_once d ⦃ r => r = true ↔ d.start_after.val = 0 ⦄ := by
  unfold hub.partition_intake.PartitionIntake.asks_at_once
  have hs : d.start_after = 0#usize ↔ d.start_after.val = 0 := by
    constructor <;> intro h <;> scalar_tac
  simp [WP.spec_ok, hs]

theorem the_partitioner_chooses_only_with_consumers_after_the_start (d : Intake) (attached : Usize) :
    hub.partition_intake.PartitionIntake.routes d attached ⦃ r =>
      r = true ↔ d.initialized = true ∧ 0 < attached.val ⦄ := by
  unfold hub.partition_intake.PartitionIntake.routes
  have hgt : attached > 0#usize ↔ 0 < attached.val := by
    constructor <;> intro h <;> scalar_tac
  cases h : d.initialized <;> simp [WP.spec_ok, hgt]

theorem there_is_room_below_the_buffer_size (d : Intake) (buffered : Usize) :
    hub.partition_intake.PartitionIntake.has_room d buffered ⦃ r =>
      r = true ↔ buffered.val < d.buffer_size.val ⦄ := by
  unfold hub.partition_intake.PartitionIntake.has_room
  have hlt : buffered < d.buffer_size ↔ buffered.val < d.buffer_size.val := by
    constructor <;> intro h <;> scalar_tac
  simp [WP.spec_ok, hlt]

/- So the element that the hub asks for still fits into the buffer. -/
theorem the_hub_goes_on_only_with_room_after_the_start (d : Intake) (buffered : Usize) :
    hub.partition_intake.PartitionIntake.goes_on d buffered ⦃ r =>
      r = true ↔ d.initialized = true ∧ buffered.val < d.buffer_size.val ⦄ := by
  unfold hub.partition_intake.PartitionIntake.goes_on hub.partition_intake.PartitionIntake.has_room
  have hlt : buffered < d.buffer_size ↔ buffered.val < d.buffer_size.val := by
    constructor <;> intro h <;> scalar_tac
  cases h : d.initialized <;> simp [WP.spec_ok, hlt]

theorem the_hub_hears_of_half_a_buffer (d : Intake) (buffered : Usize) :
    hub.partition_intake.PartitionIntake.is_half_full d buffered ⦃ r =>
      r = true ↔ buffered.val = half d.buffer_size.val ⦄ := by
  unfold hub.partition_intake.PartitionIntake.is_half_full half
  step as ⟨ i, hi ⟩
  step as ⟨ i1, hi1 ⟩
  step as ⟨ i2, hi2 ⟩
  have he : buffered = i2 ↔ buffered.val = d.buffer_size.val / 2 + d.buffer_size.val % 2 := by
    constructor <;> intro h <;> scalar_tac
  simp [he]

/- Consumers that empty a full buffer pass this number, so the hub hears of the room. -/
theorem half_a_buffer_lies_between_empty_and_full (size : Usize) (h : 0 < size.val) :
    0 < half size.val ∧ half size.val ≤ size.val := by
  unfold half
  constructor <;> scalar_tac

end StreamHub.Proofs
