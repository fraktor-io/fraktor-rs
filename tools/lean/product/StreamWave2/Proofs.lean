/-
Proofs about `fraktor-stream-kernel-domain` Wave 2 pure decision logic (#2788) against
Apache Pekko v2.0.0 (`ActorGraphInterpreter.scala:459-508,718-722,839-861`) and
`crates/stream/kernel/specs/interface/stream_sub_fusing_boundary_contract.qnt`:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `shell_event_limit_always_positive` | `stream_sub_fusing_boundary_contract.qnt` | `offerWork`, `handleResume` |
| `interpreter_limit_le_actor_and_shell` | `stream_sub_fusing_boundary_contract.qnt` | `offerWork`, `handleResume`, `turnBounded`, `shellCapped` |
| `remaining_actor_quota_bounded` | `stream_sub_fusing_boundary_contract.qnt` | `offerWork`, `handleResume`, `turnBounded`, `shellCapped` |
| `should_yield_turn_iff_zero` | `stream_sub_fusing_boundary_contract.qnt` | `offerWork`, `handleResume` |
| `flush_kind_classifies_empty_single_batch` | `stream_sub_fusing_boundary_contract.qnt` | `emitOne`, `emitThree` |
| `next_len_after_enqueue_bounded` | `stream_sub_fusing_boundary_contract.qnt` | `emitThree`, `elementsConserved` |
-/
import StreamWave2.Types
import StreamWave2.Funs

namespace StreamWave2.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

open interpreter.shell_event_budget
open boundary.output_batch_flush_kind
open boundary.output_batch_policy

/- Informal: `shell_event_limit` never fails and always returns a positive `u32` (at least `16`),
even when `input_buffer_max = 0` or `input_buffer_max = u32::MAX`. -/
theorem shell_event_limit_always_positive (input_buffer_max : Std.U32) :
    ShellEventBudget.shell_event_limit input_buffer_max ⦃ r => 0 < r.val ⦄ := by
  unfold ShellEventBudget.shell_event_limit
  simp only [ShellEventBudget.SHELL_EVENT_LIMIT_MULTIPLIER]
  split_ifs with h0
  · simp only [bind_ok]
    step as ⟨lim, hlim⟩
    split_ifs with hgt
    · simp only [WP.spec_ok]
      decide
    · step as ⟨res, hres⟩
      scalar_tac
  · simp only [bind_ok]
    step as ⟨lim, hlim⟩
    split_ifs with hgt
    · simp only [WP.spec_ok]
      decide
    · have hle : input_buffer_max.val ≤ U32.max / 16 := by
        simp only [U32.rMax] at hlim
        scalar_tac
      step as ⟨res, hres⟩
      scalar_tac

/- Informal: `interpreter_limit` always succeeds and returns `min(actor_limit, shell_limit)`,
bounded above by both `actor_limit` and `shell_limit`. -/
theorem interpreter_limit_le_actor_and_shell (actor_limit shell_limit : Std.U32) :
    ShellEventBudget.interpreter_limit actor_limit shell_limit ⦃ r =>
      r.val ≤ actor_limit.val ∧ r.val ≤ shell_limit.val ⦄ := by
  unfold ShellEventBudget.interpreter_limit
  split_ifs with h
  · simp only [WP.spec_ok]
    exact ⟨Nat.le_refl _, by scalar_tac⟩
  · simp only [WP.spec_ok]
    exact ⟨by scalar_tac, Nat.le_refl _⟩

/- Informal: `remaining_actor_quota` never underflows or overflows over the full `u32` domain,
and its result is always `≤ actor_limit`. -/
theorem remaining_actor_quota_bounded
    (actor_limit interpreter_limit remaining : Std.U32) :
    ShellEventBudget.remaining_actor_quota actor_limit interpreter_limit remaining ⦃ r =>
      r.val ≤ actor_limit.val ⦄ := by
  unfold ShellEventBudget.remaining_actor_quota
  split_ifs with h1
  · simp only [bind_ok]
    split_ifs with h2
    · simp only [bind_ok]
      step as ⟨i, hi⟩
      step as ⟨res, hres⟩
      scalar_tac
    · simp only [bind_ok]
      step as ⟨i, hi⟩
      step as ⟨res, hres⟩
      scalar_tac
  · simp only [bind_ok]
    split_ifs with h2
    · simp only [bind_ok]
      step as ⟨i, hi⟩
      step as ⟨res, hres⟩
      scalar_tac
    · simp only [bind_ok]
      step as ⟨i, hi⟩
      step as ⟨res, hres⟩
      scalar_tac

/- Informal: `should_yield_turn` returns `true` iff `remaining_quota = 0#u32`. -/
theorem should_yield_turn_iff_zero (remaining_quota : Std.U32) :
    ShellEventBudget.should_yield_turn remaining_quota = ok (decide (remaining_quota = 0#u32)) := by
  unfold ShellEventBudget.should_yield_turn
  rfl

/- Informal: `flush_kind` maps `0` to `None`, `1` to `Single`, and any `n ≥ 2` to `Batch`. -/
theorem flush_kind_classifies_empty_single_batch (buffered_len : Std.U32) :
    (buffered_len = 0#u32 → OutputBatchPolicy.flush_kind buffered_len = ok OutputBatchFlushKind.None) ∧
    (buffered_len = 1#u32 → OutputBatchPolicy.flush_kind buffered_len = ok OutputBatchFlushKind.Single) ∧
    (2 ≤ buffered_len.val → OutputBatchPolicy.flush_kind buffered_len = ok OutputBatchFlushKind.Batch) := by
  refine ⟨?_, ?_, ?_⟩
  · intro h0
    subst h0
    unfold OutputBatchPolicy.flush_kind
    rfl
  · intro h1
    subst h1
    unfold OutputBatchPolicy.flush_kind
    rfl
  · intro h2
    unfold OutputBatchPolicy.flush_kind
    have hne0 : buffered_len ≠ 0#u32 := by scalar_tac
    have hne1 : buffered_len ≠ 1#u32 := by scalar_tac
    simp [hne0, hne1]

/- Informal: `next_len_after_enqueue` never overflows over the full `u32` domain and always
returns a value in `[1, MAX_BATCH_SIZE]`. -/
theorem next_len_after_enqueue_bounded (buffered_len : Std.U32) :
    OutputBatchPolicy.next_len_after_enqueue buffered_len ⦃ r =>
      1 ≤ r.val ∧ r.val ≤ OutputBatchPolicy.MAX_BATCH_SIZE.val ⦄ := by
  unfold OutputBatchPolicy.next_len_after_enqueue
  simp only [OutputBatchPolicy.MAX_BATCH_SIZE]
  split_ifs with h
  · simp only [WP.spec_ok]
    exact ⟨by decide, by decide⟩
  · step as ⟨res, hres⟩
    exact ⟨by scalar_tac, by scalar_tac⟩

/- Apache Pekko v2.0.0, ActorGraphInterpreter.scala:60-61,561-570.
The subscriber accepts batches exactly when the receiving boundary lacks the marker
(`unbatched_input_boundary_contract.qnt`, batchedBuffersUntilFlush). -/
theorem unbatched_input_disables_batching (u : Bool) :
    OutputBatchPolicy.should_batch u = ok (!u) := by
  cases u <;> rfl

/- Apache Pekko v2.0.0, ActorGraphInterpreter.scala:457-461 and TlsGraphStage.scala:1267-1274.
The marked subscriber receives a single element before another port can cancel
(`unbatched_input_boundary_contract.qnt`, unbatchedNeverBuffers). -/
theorem unbatched_input_sends_immediately (u : Bool) :
    OutputBatchPolicy.sends_immediately u = ok u := by
  cases u <;> rfl

/- Apache Pekko v2.0.0, ActorGraphInterpreter.scala:457-461,561-570.
A push has exactly one delivery path, with neither loss nor duplication. -/
theorem batching_and_immediate_are_mutually_exclusive (u : Bool) :
    (do
      let batch ← OutputBatchPolicy.should_batch u
      let immediate ← OutputBatchPolicy.sends_immediately u
      ok (batch != immediate)) = ok true := by
  rw [unbatched_input_disables_batching, bind_ok, unbatched_input_sends_immediately, bind_ok]
  cases u <;> rfl

end StreamWave2.Proofs
