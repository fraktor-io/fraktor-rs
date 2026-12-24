/-
Proofs about `fraktor-stream-kernel-domain::hub` (#2470, #2471). The producers of a MergeHub follow
`crates/stream/bundle/specs/merge_hub_internals.qnt`, and the PartitionHub follows
`crates/stream/kernel/specs/hub.qnt`. `Accounted size s d coming unread` is the invariant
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
| `partition_hub_needs_a_buffer` | `Hub.scala:1282`, outside the model (`PARTITION_BUF` is positive) |
| `new_intake_has_not_started` | `initStartingAfter` |
| `start_counts_every_registration` | `partitionProcessRegistrations`, `partitionCountsEveryRegistration` |
| `waiting_elements_go_out_after_the_start` | `partitionProcessRegistrations`, `partitionWaitsOnlyWithoutConsumers` |
| `an_element_is_taken_only_when_it_can_be_published` | `partitionCanPublish`, `partitionOfferRefused` |
| `nothing_is_taken_before_the_start` | `partitionStartsWithEnoughConsumers` |
| `an_element_waits_only_without_consumers` | `partitionWait`, `partitionRoute`, `partitionWaitsOnlyWithoutConsumers` |
| `partition_buffer_stays_bounded` | `partitionBufferBounded` |
| `an_element_goes_only_to_the_chosen_attached_consumer` | `partitionRoute`, `partitionRoutesOnlyToActive`, `partitionFollowsPartitioner` |
| `only_an_id_that_was_not_offered_is_unknown` | `partitionPublishUnknown` |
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

theorem waiting_elements_go_out_after_the_start (d : Intake) (attached : Usize) :
    hub.partition_intake.PartitionIntake.releases_waiting d attached ⦃ r =>
      r = true ↔ d.initialized = true ∧ 0 < attached.val ⦄ := by
  unfold hub.partition_intake.PartitionIntake.releases_waiting
  have hgt : attached > 0#usize ↔ 0 < attached.val := by
    constructor <;> intro h <;> scalar_tac
  cases h : d.initialized <;> simp [WP.spec_ok, hgt]

/- All cases of `admit` in one formula. -/
private theorem admit_eq (d : Intake) (isOpen : Bool) (buffered attached : Usize) :
    hub.partition_intake.PartitionIntake.admit d isOpen buffered attached =
      ok (if isOpen = true ∧ buffered.val < d.buffer_size.val ∧
            (d.initialized = true ∨ d.start_after.val = 0)
          then (if attached.val = 0 then .Wait else .Route) else .Refuse) := by
  unfold hub.partition_intake.PartitionIntake.admit hub.partition_intake.PartitionIntake.has_started
  have hs : d.start_after = 0#usize ↔ d.start_after.val = 0 := by
    constructor <;> intro h <;> scalar_tac
  have ha : attached = 0#usize ↔ attached.val = 0 := by
    constructor <;> intro h <;> scalar_tac
  have hge : buffered ≥ d.buffer_size ↔ d.buffer_size.val ≤ buffered.val := by
    constructor <;> intro h <;> scalar_tac
  have hb : (buffered.val < d.buffer_size.val ∧ ¬ d.buffer_size.val ≤ buffered.val) ∨
      (d.buffer_size.val ≤ buffered.val ∧ ¬ buffered.val < d.buffer_size.val) := by
    scalar_tac
  rcases hb with ⟨h1, h2⟩ | ⟨h1, h2⟩ <;> cases isOpen <;> cases d.initialized <;>
    by_cases h3 : d.start_after.val = 0 <;> by_cases h4 : attached.val = 0 <;>
    simp [hs, ha, hge, h1, h2, h3, h4]

theorem an_element_is_taken_only_when_it_can_be_published
    (d : Intake) (isOpen : Bool) (buffered attached : Usize) :
    hub.partition_intake.PartitionIntake.admit d isOpen buffered attached ⦃ r =>
      r ≠ .Refuse ↔ isOpen = true ∧ buffered.val < d.buffer_size.val ∧
        (d.initialized = true ∨ d.start_after.val = 0) ⦄ := by
  rw [admit_eq]
  simp only [WP.spec_ok]
  split_ifs with h ha
  · exact ⟨fun _ => h, fun _ e => by cases e⟩
  · exact ⟨fun _ => h, fun _ e => by cases e⟩
  · exact ⟨fun e => absurd rfl e, fun hc => absurd hc h⟩

theorem nothing_is_taken_before_the_start (d : Intake) (isOpen : Bool) (buffered attached : Usize)
    (h : d.initialized = false) (hs : 0 < d.start_after.val) :
    hub.partition_intake.PartitionIntake.admit d isOpen buffered attached ⦃ r => r = .Refuse ⦄ := by
  rw [admit_eq]
  simp only [WP.spec_ok]
  have hc : ¬ (isOpen = true ∧ buffered.val < d.buffer_size.val ∧
      (d.initialized = true ∨ d.start_after.val = 0)) := by
    rintro ⟨_, _, hi | h0⟩
    · simp [h] at hi
    · scalar_tac
  split_ifs
  rfl

theorem an_element_waits_only_without_consumers
    (d : Intake) (isOpen : Bool) (buffered attached : Usize) :
    hub.partition_intake.PartitionIntake.admit d isOpen buffered attached ⦃ r =>
      (r = .Wait → attached.val = 0) ∧ (r = .Route → 0 < attached.val) ⦄ := by
  rw [admit_eq]
  simp only [WP.spec_ok]
  split_ifs with h ha
  · exact ⟨fun _ => ha, fun e => (by cases e)⟩
  · exact ⟨fun e => (by cases e), fun _ => Nat.pos_of_ne_zero ha⟩
  · exact ⟨fun e => (by cases e), fun e => (by cases e)⟩

theorem partition_buffer_stays_bounded
    (d : Intake) (isOpen : Bool) (buffered attached : Usize) :
    hub.partition_intake.PartitionIntake.admit d isOpen buffered attached ⦃ r =>
      r ≠ .Refuse → buffered.val + 1 ≤ d.buffer_size.val ⦄ := by
  rw [admit_eq]
  simp only [WP.spec_ok]
  split_ifs with h ha
  · exact fun _ => h.2.1
  · exact fun _ => h.2.1
  · exact fun e => absurd rfl e

theorem an_element_goes_only_to_the_chosen_attached_consumer
    (chosen : Option Usize) (offered attached : Bool) (id : Usize) :
    hub.partition_route.PartitionRoute.judge chosen offered attached ⦃ r =>
      r = .Deliver id ↔ chosen = some id ∧ offered = true ∧ attached = true ⦄ := by
  unfold hub.partition_route.PartitionRoute.judge
  cases chosen <;> cases offered <;> cases attached <;> simp [WP.spec_ok]

theorem only_an_id_that_was_not_offered_is_unknown
    (chosen : Option Usize) (offered attached : Bool) (id : Usize) :
    hub.partition_route.PartitionRoute.judge chosen offered attached ⦃ r =>
      r = .Unknown id ↔ chosen = some id ∧ offered = false ⦄ := by
  unfold hub.partition_route.PartitionRoute.judge
  cases chosen <;> cases offered <;> cases attached <;> simp [WP.spec_ok]

end StreamHub.Proofs
