/-
Proofs about `fraktor-stream-kernel-domain::async_slots` (#1893, stage 6B-2) against the
stage 6A Quint specification `crates/stream/kernel/specs/interface/async_callback_map_contract.qnt`:

| Theorem | Quint invariant / action / operator |
|---|---|
| `validate_ok_implies_at_least_one` | `isValidParallelism` |
| `validate_rejects_below_one` | `isValidParallelism(0)` is false |
| `new_budget_is_empty` | `init` (`inFlight = 0`) |
| `take_never_exceeds_parallelism` | `mapPushPartition*`, `inFlightLeqParallelism` |
| `take_refused_when_full` | `mapPushPartition*` guard `inFlight < MAX_PARALLELISM` |
| `release_keeps_bound` | `emitHeadOrdered` / `emitUnordered`, `inFlightLeqParallelism` |
| `pre_start_queues` | `cbInvokePreStart` |
| `running_dispatches` | `cbInvokeRunning` |
| `stopped_rejects_every_invoke` | `cbInvokeAfterStopFeedback`, `noHandlerAfterStop` |
| `stop_is_final` | `cbStop` (no way back to `Initialized`) |
| `stopped_never_runs_handler` | `noHandlerAfterStop` |
| `pending_head_never_emits` | `emitHeadOrdered` guard `headReady`, `orderedOutputPreservesSeq` |
| `emit_requires_succeeded_head` | `emitHeadOrdered` |
| `decider_answer_is_cached` | `failSlotStop`, `deciderCalledAtMostOncePerSlot` |
| `resolved_cache_needs_no_evaluation` | `deciderCalledAtMostOncePerSlot` |

The tenancy of a reused slot is proven against
`crates/stream/kernel/specs/impl/map_async_slot_pool_impl.qnt`. Pekko makes a `Holder` for each
element (`Ops.scala:1323-1347`), so what an earlier element left behind never reaches a later one:

| Theorem | Quint invariant / action / operator |
|---|---|
| `new_slot_admits_nobody` | `fresh`, `admits` |
| `leased_slot_admits_nobody` | `admits`, between `isNext` and `pushed` |
| `occupied_slot_admits_only_its_generation` | `admits`, `aSlotKnowsItsElement` |
| `vacated_slot_admits_nobody` | `settleLate` into a free slot |
| `lease_counts_modulo_two_pow_64` | `pushed` (`generations`) |
| `earlier_lease_is_refused` | `settleLate` into the slot of a later element |
| `generation_returns_after_two_pow_64_leases` | the bound of `earlier_lease_is_refused` |
-/
import StreamAsyncSlots.Types
import StreamAsyncSlots.Funs

namespace StreamAsyncSlots.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev Phase := async_slots.async_callback_phase.AsyncCallbackPhase
abbrev Budget := async_slots.in_flight_budget.InFlightBudget
abbrev Parallelism := async_slots.map_async_parallelism.MapAsyncParallelism
abbrev Cache := async_slots.directive_cache.DirectiveCache
abbrev Directive := supervision.supervision_directive.SupervisionDirective
abbrev Head := async_slots.head_slot.HeadSlot
abbrev Emit := async_slots.ordered_emit_decision.OrderedEmitDecision

-- ============================================================================
-- 1. Parallelism (`require(parallelism >= 1)`)
-- ============================================================================

/- Informal: a parallelism that passes `validate` holds at least one element. -/
theorem validate_ok_implies_at_least_one (p : I32) :
    async_slots.map_async_parallelism.MapAsyncParallelism.validate p ⦃ res =>
      ∀ v, res = .Ok v → 1 ≤ v.value.val ⦄ := by
  unfold async_slots.map_async_parallelism.MapAsyncParallelism.validate
  split
  · rename_i hp
    have h1 : 1 ≤ p.val := by scalar_tac
    have hle : p.val ≤ 2147483647 := by scalar_tac
    simp only [lift, bind_ok, WP.spec_ok]
    intro v hv
    cases hv
    simp only [IScalar.hcast_val_eq]
    rw [Int.emod_eq_of_lt (by scalar_tac) (by simp; scalar_tac)]
    scalar_tac
  · simp

/- Informal: a parallelism below one is rejected (`"parallelism must be at least 1"`). -/
theorem validate_rejects_below_one (p : I32) (h : p.val < 1) :
    async_slots.map_async_parallelism.MapAsyncParallelism.validate p = ok (.Err .MustBeAtLeastOne) := by
  unfold async_slots.map_async_parallelism.MapAsyncParallelism.validate
  have hnot : ¬ (p >= 1#i32) := by scalar_tac
  simp [hnot]

-- ============================================================================
-- 2. In-flight budget (`inFlightLeqParallelism`)
-- ============================================================================

/- Informal: a new stage holds nothing, against the validated parallelism. -/
theorem new_budget_is_empty (p : Parallelism) :
    async_slots.in_flight_budget.InFlightBudget.new p ⦃ b => b.held.val = 0 ∧ b.parallelism = p.value ⦄ := by
  unfold async_slots.in_flight_budget.InFlightBudget.new
    async_slots.map_async_parallelism.MapAsyncParallelism.get
  simp

/- Informal: taking one more element keeps the held count within the parallelism. -/
theorem take_never_exceeds_parallelism (b : Budget) :
    async_slots.in_flight_budget.InFlightBudget.take b ⦃ r =>
      ∀ b', r = some b' → b'.held.val ≤ b'.parallelism.val ∧ b'.parallelism = b.parallelism ⦄ := by
  unfold async_slots.in_flight_budget.InFlightBudget.take
  split
  · rename_i hlt
    step as ⟨ i, hi ⟩
    intro b' hb'
    cases hb'
    refine ⟨?_, rfl⟩
    show i.val ≤ b.parallelism.val
    scalar_tac
  · simp

/- Informal: a full budget refuses another element: the stage does not pull. -/
theorem take_refused_when_full (b : Budget) (h : b.parallelism.val ≤ b.held.val) :
    async_slots.in_flight_budget.InFlightBudget.take b = ok none := by
  unfold async_slots.in_flight_budget.InFlightBudget.take
  have hnot : ¬ (b.held < b.parallelism) := by scalar_tac
  simp [hnot]

/- Informal: releasing an element keeps the held count within the parallelism. -/
theorem release_keeps_bound (b : Budget) (h : b.held.val ≤ b.parallelism.val) :
    async_slots.in_flight_budget.InFlightBudget.release b ⦃ b' => b'.held.val ≤ b'.parallelism.val ⦄ := by
  unfold async_slots.in_flight_budget.InFlightBudget.release
  split
  · simp only [WP.spec_ok]
    exact h
  · rename_i hne
    step as ⟨ i, hi ⟩
    show i.val ≤ b.parallelism.val
    scalar_tac

-- ============================================================================
-- 3. Callback phase (`preStartDeliveredBeforeRunning`, `noHandlerAfterStop`)
-- ============================================================================

/- Informal: before the stage starts, an event is queued for `onStart`. -/
theorem pre_start_queues :
    async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke .PreStart = ok .Queue := by
  rfl

/- Informal: while the stage runs, an event goes to the interpreter. -/
theorem running_dispatches :
    async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke .Running = ok .Dispatch := by
  rfl

/- Informal: once the stage stopped, every event is rejected. -/
theorem stopped_rejects_every_invoke (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke s) = ok .Reject := by
  simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke, bind_ok]

/- Informal: a stopped callback never starts again. -/
theorem stop_is_final (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.on_start s) = ok .Stopped := by
  simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.on_start, bind_ok]

/- Informal: after the stop, a queued event does not run its handler. -/
theorem stopped_never_runs_handler (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.runs_handler s) = ok false := by
  simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.runs_handler, bind_ok]

-- ============================================================================
-- 4. Ordered emission (`orderedOutputPreservesSeq`)
-- ============================================================================

/- Informal: a head that has not completed blocks the line, whatever downstream does. -/
theorem pending_head_never_emits (o : Bool) :
    async_slots.ordered_emit_decision.OrderedEmitDecision.decide .Pending o = ok .PullIfNeeded := by
  rfl

/- Informal: the stage emits only a completed head, and only when downstream pulled. -/
theorem emit_requires_succeeded_head (h : Head) (o : Bool) :
    async_slots.ordered_emit_decision.OrderedEmitDecision.decide h o ⦃ d =>
      d = .Emit → h = .Succeeded ∧ o = true ⦄ := by
  unfold async_slots.ordered_emit_decision.OrderedEmitDecision.decide
  cases h <;> cases o <;> simp

-- ============================================================================
-- 5. Decider cache (`deciderCalledAtMostOncePerSlot`)
-- ============================================================================

/- Informal: the first answer is kept: a second resolution returns it, not the fresh one. -/
theorem decider_answer_is_cached (d1 d2 : Directive) :
    (do let c ← async_slots.directive_cache.DirectiveCache.new
        let (c1, r1) ← async_slots.directive_cache.DirectiveCache.resolve c d1
        let (_, r2) ← async_slots.directive_cache.DirectiveCache.resolve c1 d2
        ok (r1, r2)) = ok (d1, d1) := by
  simp [async_slots.directive_cache.DirectiveCache.new, async_slots.directive_cache.DirectiveCache.resolve, bind_ok]

/- Informal: once resolved, the cache never asks the decider again. -/
theorem resolved_cache_needs_no_evaluation (c : Cache) (d : Directive) :
    (do let (c1, _) ← async_slots.directive_cache.DirectiveCache.resolve c d
        async_slots.directive_cache.DirectiveCache.needs_evaluation c1) = ok false := by
  rcases c with ⟨ cached ⟩
  cases cached <;>
    simp [async_slots.directive_cache.DirectiveCache.resolve, async_slots.directive_cache.DirectiveCache.needs_evaluation, core.option.Option.is_none, bind_ok]

-- ============================================================================
-- 6. Tenancy of a reused slot (`aSlotKnowsItsElement`, `settleLate`)
-- ============================================================================

abbrev Tenancy := async_slots.slot_tenancy.SlotTenancy
open async_slots.slot_tenancy.SlotTenancy in
/-- The slot after it served `n` more elements, the last of which still occupies it. -/
def serve : Nat → Tenancy → Result Tenancy
  | 0, t => ok t
  | n + 1, t => do
    let served ← serve n t
    let empty ← vacate served
    let leased ← lease empty
    occupy leased

/- Informal: a slot that was never leased admits no generation, not even its own zero. -/
theorem new_slot_admits_nobody (g : U64) :
    (do let t ← async_slots.slot_tenancy.SlotTenancy.new
        async_slots.slot_tenancy.SlotTenancy.admits t g) = ok false := by
  simp [async_slots.slot_tenancy.SlotTenancy.new, async_slots.slot_tenancy.SlotTenancy.admits]

/- Informal: a leased slot admits no one until its element occupies it. -/
theorem leased_slot_admits_nobody (t : Tenancy) (g : U64) :
    (do let leased ← async_slots.slot_tenancy.SlotTenancy.lease t
        async_slots.slot_tenancy.SlotTenancy.admits leased g) = ok false := by
  simp [async_slots.slot_tenancy.SlotTenancy.lease, async_slots.slot_tenancy.SlotTenancy.admits, lift]

/- Informal: once the element has left, its own generation is refused as well. -/
theorem vacated_slot_admits_nobody (t : Tenancy) (g : U64) :
    (do let empty ← async_slots.slot_tenancy.SlotTenancy.vacate t
        async_slots.slot_tenancy.SlotTenancy.admits empty g) = ok false := by
  simp [async_slots.slot_tenancy.SlotTenancy.vacate, async_slots.slot_tenancy.SlotTenancy.admits]

/- Informal: an occupied slot admits one generation, the one it reports, whatever `g` is. -/
theorem occupied_slot_admits_only_its_generation (t : Tenancy) (g : U64) :
    (do let held ← async_slots.slot_tenancy.SlotTenancy.occupy t
        let own ← async_slots.slot_tenancy.SlotTenancy.impl.generation held
        let admitted ← async_slots.slot_tenancy.SlotTenancy.admits held g
        ok (own, admitted)) ⦃ r => r.2 = true ↔ g.val = r.1.val ⦄ := by
  simp only [async_slots.slot_tenancy.SlotTenancy.occupy, async_slots.slot_tenancy.SlotTenancy.impl.generation,
    async_slots.slot_tenancy.SlotTenancy.admits, bind_ok, WP.spec_ok, ite_true]
  constructor
  · intro h
    rw [of_decide_eq_true h]
  · intro h
    exact decide_eq_true (UScalar.eq_of_val_eq h.symm)

/- Informal: `n` more elements move the generation by `n` modulo `2^64`, from any generation. -/
theorem lease_counts_modulo_two_pow_64 (n : Nat) (t : Tenancy) :
    ∃ s, serve n t = ok s ∧ s.generation.val = (t.generation.val + n) % 2 ^ 64 ∧ (0 < n → s.occupied = true) := by
  induction n with
  | zero =>
    refine ⟨t, rfl, ?_, by simp⟩
    have h : t.generation.val < 2 ^ 64 := by scalar_tac
    exact (Nat.mod_eq_of_lt h).symm
  | succ n ih =>
    obtain ⟨s, hs, hg, -⟩ := ih
    refine ⟨⟨core.num.U64.wrapping_add s.generation 1#u64, true⟩, ?_, ?_, fun _ => rfl⟩
    · simp [serve, hs, async_slots.slot_tenancy.SlotTenancy.vacate, async_slots.slot_tenancy.SlotTenancy.lease,
        async_slots.slot_tenancy.SlotTenancy.occupy, lift]
    · have h : (core.num.U64.wrapping_add s.generation 1#u64).val = (s.generation.val + 1) % 2 ^ 64 := by
        rw [core.num.U64.wrapping_add_val_eq]
        simp only [UScalar.size, UScalarTy.numBits]
        rfl
      rw [h, hg, Nat.mod_add_mod, Nat.add_assoc]

/- Informal: less than one whole round never leads back to the start. -/
theorem less_than_a_round_moves (a n m : Nat) (ha : a < m) (h0 : 0 < n) (h1 : n < m) : (a + n) % m ≠ a := by
  rcases Nat.lt_or_ge (a + n) m with hlt | hge
  · rw [Nat.mod_eq_of_lt hlt]
    exact Nat.ne_of_gt (Nat.lt_add_of_pos_right h0)
  · have hback : a + n - m < a := by
      refine Nat.sub_lt_left_of_lt_add hge ?_
      rw [Nat.add_comm m a]
      exact Nat.add_lt_add_left h1 a
    rw [Nat.mod_eq_sub_mod hge, Nat.mod_eq_of_lt (Nat.lt_trans hback ha)]
    exact Nat.ne_of_lt hback

/- Informal: the lease of an element is refused while the slot serves any of the next `2^64 - 1`
elements, whatever its generation is. -/
theorem earlier_lease_is_refused (t : Tenancy) (n : Nat) (h0 : 0 < n) (h1 : n < 2 ^ 64) :
    (do let later ← serve n t
        async_slots.slot_tenancy.SlotTenancy.admits later t.generation) = ok false := by
  have ht : t.generation.val < 2 ^ 64 := by scalar_tac
  obtain ⟨s, hs, hg, ho⟩ := lease_counts_modulo_two_pow_64 n t
  have hne : s.generation ≠ t.generation := fun h =>
    less_than_a_round_moves _ n _ ht h0 h1 (hg.symm.trans (congrArg UScalar.val h))
  rw [hs, bind_ok, async_slots.slot_tenancy.SlotTenancy.admits, ho h0, ite_eq_left rfl, decide_eq_false hne]

/- Informal: the bound is sharp: after exactly `2^64` more elements the generation is back. -/
theorem generation_returns_after_two_pow_64_leases (t : Tenancy) :
    (do let later ← serve (2 ^ 64) t
        async_slots.slot_tenancy.SlotTenancy.admits later t.generation) = ok true := by
  obtain ⟨s, hs, hg, ho⟩ := lease_counts_modulo_two_pow_64 (2 ^ 64) t
  have ht : t.generation.val < 2 ^ 64 := by scalar_tac
  have he : s.generation = t.generation := by
    apply UScalar.eq_of_val_eq
    rw [hg, Nat.add_mod_right, Nat.mod_eq_of_lt ht]
  rw [hs, bind_ok, async_slots.slot_tenancy.SlotTenancy.admits, ho (Nat.two_pow_pos 64), ite_eq_left rfl,
    decide_eq_true he]

end StreamAsyncSlots.Proofs
