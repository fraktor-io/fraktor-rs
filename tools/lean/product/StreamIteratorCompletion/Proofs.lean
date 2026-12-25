import StreamIteratorCompletion.Generated

/- crates/stream/kernel/specs/interface/basic_sources_sinks_contract.qnt
   iteratorCompletesOnLastPush covers exact exhaustion. For await_positive_bound,
   iteratorPull preserves positiveBoundAwaitsDemand even with a filtered tail.
   unknownIteratorPull and unknownBoundAwaitsDemand
   supply the case for await_unknown_bound until next returns None. -/
namespace StreamIteratorCompletion

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain.lifecycle.iterator_completion

theorem complete_on_last_push (remaining : Usize) (h : remaining.val = 0) :
    IteratorCompletion.after_push (some remaining) = ok IteratorCompletion.Complete := by
  simp [IteratorCompletion.after_push, h]

theorem await_positive_bound (remaining : Usize) (h : remaining.val ≠ 0) :
    IteratorCompletion.after_push (some remaining) = ok IteratorCompletion.AwaitDemand := by
  cases he : remaining.val with
  | zero => exact False.elim (h he)
  | succ _ => simp [IteratorCompletion.after_push, he]

theorem await_unknown_bound :
    IteratorCompletion.after_push none = ok IteratorCompletion.AwaitDemand := by
  rfl

end StreamIteratorCompletion
