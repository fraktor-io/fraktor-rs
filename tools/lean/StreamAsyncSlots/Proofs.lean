import HeavyQueueGuard
/-
Proofs about `fraktor-stream-kernel-domain::async_slots` (#1893, stage 6B-2) against the
stage 6A Quint specification `crates/fraktor-stream-kernel/specs/async_callback_map.qnt`:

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
    first
      | (
        simp only [lift, bind_ok, WP.spec_ok]
        intro v hv
        cases hv
        have h1 : 1 ≤ p.val := by scalar_tac
        have hmod : p.val % 2 ^ UScalarTy.U32.numBits = p.val := by
          apply Int.emod_eq_of_lt
          · scalar_tac
          · have : p.val ≤ 2147483647 := by scalar_tac
            simp only [UScalarTy.numBits]
            first
              | scalar_tac
              | (norm_num; exact lt_of_le_of_lt this (by decide))
        rw [IScalar.hcast_val_eq, hmod]
        exact Int.lt_toNat.mpr (by simpa using h1))
      | (simp only [lift, bind_ok, WP.spec_ok]
         intro v hv
         cases hv
         simp only [IScalar.hcast_val_eq]
         rw [Int.emod_eq_of_lt (by scalar_tac) (by simp; scalar_tac)]
         scalar_tac)
      | (simp [lift, IScalar.hcast_val_eq]
         rw [Int.emod_eq_of_lt (by scalar_tac) (by scalar_tac)]
         scalar_tac)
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
    try simp only [WP.spec_ok]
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
    try simp only [WP.spec_ok]
    show i.val ≤ b.parallelism.val
    scalar_tac

-- ============================================================================
-- 3. Callback phase (`preStartDeliveredBeforeRunning`, `noHandlerAfterStop`)
-- ============================================================================

/- Informal: before the stage starts, an event is queued for `onStart`. -/
theorem pre_start_queues :
    async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke .PreStart = ok .Queue := by
  first
    | rfl
    | simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke, bind_ok]
    | (unfold async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke; simp)

/- Informal: while the stage runs, an event goes to the interpreter. -/
theorem running_dispatches :
    async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke .Running = ok .Dispatch := by
  first
    | rfl
    | simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke, bind_ok]
    | (unfold async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke; simp)

/- Informal: once the stage stopped, every event is rejected. -/
theorem stopped_rejects_every_invoke (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke s) = ok .Reject := by
  first
    | rfl
    | simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke, bind_ok]
    | (unfold async_slots.async_callback_phase.AsyncCallbackPhase.on_stop async_slots.async_callback_phase.AsyncCallbackPhase.on_invoke; simp)

/- Informal: a stopped callback never starts again. -/
theorem stop_is_final (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.on_start s) = ok .Stopped := by
  first
    | rfl
    | simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.on_start, bind_ok]
    | (unfold async_slots.async_callback_phase.AsyncCallbackPhase.on_stop async_slots.async_callback_phase.AsyncCallbackPhase.on_start; simp)

/- Informal: after the stop, a queued event does not run its handler. -/
theorem stopped_never_runs_handler (p : Phase) :
    (do let s ← async_slots.async_callback_phase.AsyncCallbackPhase.on_stop p
        async_slots.async_callback_phase.AsyncCallbackPhase.runs_handler s) = ok false := by
  first
    | rfl
    | simp [async_slots.async_callback_phase.AsyncCallbackPhase.on_stop, async_slots.async_callback_phase.AsyncCallbackPhase.runs_handler, bind_ok]
    | (unfold async_slots.async_callback_phase.AsyncCallbackPhase.on_stop async_slots.async_callback_phase.AsyncCallbackPhase.runs_handler; simp)

-- ============================================================================
-- 4. Ordered emission (`orderedOutputPreservesSeq`)
-- ============================================================================

/- Informal: a head that has not completed blocks the line, whatever downstream does. -/
theorem pending_head_never_emits (o : Bool) :
    async_slots.ordered_emit_decision.OrderedEmitDecision.decide .Pending o = ok .PullIfNeeded := by
  first
    | rfl
    | simp [async_slots.ordered_emit_decision.OrderedEmitDecision.decide, bind_ok]
    | (unfold async_slots.ordered_emit_decision.OrderedEmitDecision.decide; simp)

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
  first
    | rfl
    | simp [async_slots.directive_cache.DirectiveCache.new, async_slots.directive_cache.DirectiveCache.resolve, bind_ok]
    | (unfold async_slots.directive_cache.DirectiveCache.new async_slots.directive_cache.DirectiveCache.resolve; simp)

/- Informal: once resolved, the cache never asks the decider again. -/
theorem resolved_cache_needs_no_evaluation (c : Cache) (d : Directive) :
    (do let (c1, _) ← async_slots.directive_cache.DirectiveCache.resolve c d
        async_slots.directive_cache.DirectiveCache.needs_evaluation c1) = ok false := by
  rcases c with ⟨ cached ⟩
  cases cached <;>
    first
      | simp [async_slots.directive_cache.DirectiveCache.resolve, async_slots.directive_cache.DirectiveCache.needs_evaluation, core.option.Option.is_none, bind_ok]
      | (unfold async_slots.directive_cache.DirectiveCache.resolve async_slots.directive_cache.DirectiveCache.needs_evaluation; simp [core.option.Option.is_none])
      | (simp [async_slots.directive_cache.DirectiveCache.resolve, async_slots.directive_cache.DirectiveCache.needs_evaluation]; rfl)

end StreamAsyncSlots.Proofs
