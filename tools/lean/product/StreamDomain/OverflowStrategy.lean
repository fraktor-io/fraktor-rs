import StreamDomain.Funs

/-
Which overflow strategies an actor source accepts, proved for every strategy.

Apache Pekko v2.0.0 builds `Source.actorRef` only after `require(!overflowStrategy.isBackpressure, ...)`
(`Source.scala:759`), and only the `Backpressure` strategy answers `isBackpressure` with `true`
(`OverflowStrategy.scala:31,53-87`).
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

/-- The strategies that Pekko offers besides `backpressure` (`OverflowStrategy.scala:98-126`). -/
def withoutBackpressure : List buffering.overflow_strategy_kind.OverflowStrategyKind :=
  [.DropHead, .DropTail, .DropBuffer, .Fail]

/- Informal: `isBackpressure` holds for `Backpressure` and for no other strategy. -/
theorem overflow_strategy_is_backpressure_iff (s : buffering.overflow_strategy_kind.OverflowStrategyKind) :
    ∃ b, buffering.overflow_strategy_kind.OverflowStrategyKind.is_backpressure s = ok b ∧
      (b = true ↔ s = .Backpressure) := by
  cases s <;> simp [buffering.overflow_strategy_kind.OverflowStrategyKind.is_backpressure]

/- Informal: every strategy gets a verdict. An actor source accepts exactly the strategies besides `Backpressure`,
and it refuses exactly `Backpressure` (`Source.scala:759`). -/
theorem actor_ref_source_refuses_only_backpressure
    (s : buffering.overflow_strategy_kind.OverflowStrategyKind) :
    ∃ accepted, buffering.overflow_strategy_kind.OverflowStrategyKind.fits_actor_ref_source s = ok accepted ∧
      (accepted = true ↔ s ∈ withoutBackpressure) ∧ (accepted = false ↔ s = .Backpressure) := by
  cases s <;> simp [buffering.overflow_strategy_kind.OverflowStrategyKind.fits_actor_ref_source,
    buffering.overflow_strategy_kind.OverflowStrategyKind.is_backpressure, withoutBackpressure]

end StreamDomain.Proofs
