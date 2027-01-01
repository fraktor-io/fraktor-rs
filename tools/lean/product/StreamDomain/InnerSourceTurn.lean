import StreamDomain.Funs

/-
When `FlattenMerge` and `FlattenConcat` turn to an inner source that shows what it has, proved for every state of
`out` and of the queue.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `elements_go_at_once_iff_nothing_is_before_them` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `singleAdded`, `iterableAdded`, `noReentrantDoublePush`, `concatPreservesHeadOrder` |
| `elements_are_never_lost` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `singleAdded`, `iterableAdded` |
| `only_a_concatenation_gives_an_empty_source_a_slot` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `emptyIterableAdded`, `addEmptyIterableSource` |
| `a_merge_never_waits_with_a_failure` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `failureAdded` (`Merge`), `mergeKeepsNoSourceThatIsOver` |
| `a_concatenation_fails_exactly_when_it_would_emit` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `failureAdded` (`Concat`), `endedSourceLeavesOnRequest` |
| `a_failure_is_never_dropped` | `crates/stream/kernel/specs/interface/substream_flatten_concat_contract.qnt` | `failureAdded` |
-/

namespace StreamDomain.Proofs.InnerSourceTurn

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Turn := substream.inner_source_turn.InnerSourceTurn

/- Informal: `if (isAvailable(out) && queue.isEmpty) push(out, ..)` (`StreamOfStreams.scala:153-154,162-163`,
`FlattenConcat.scala:140-141,149-151`). An element needs demand and passes nothing that came before it. -/
theorem elements_go_at_once_iff_nothing_is_before_them (ordered available waits has_next : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_elements ordered available waits has_next = ok .AtOnce ↔
      available = true ∧ waits = false ∧ has_next = true := by
  unfold substream.inner_source_turn.InnerSourceTurn.of_elements
  cases ordered <;> cases available <;> cases waits <;> cases has_next <;> simp

/- Informal: a source with an element is emitted or enqueued in both branches of `addInflightSource` and of
`addSourceElements` (`StreamOfStreams.scala:161-172`, `FlattenConcat.scala:147-159`). -/
theorem elements_are_never_lost (ordered available waits : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_elements ordered available waits true ≠ ok .Discarded := by
  unfold substream.inner_source_turn.InnerSourceTurn.of_elements
  cases ordered <;> cases available <;> cases waits <;> simp

/- Informal: a merge looks with `if (iterator.hasNext)` before it enqueues (`StreamOfStreams.scala:174-175`). A
concatenation enqueues first when the source is not the next one, and looks later (`FlattenConcat.scala:156-158`). -/
theorem only_a_concatenation_gives_an_empty_source_a_slot (ordered available waits : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_elements ordered available waits false = ok .Queued ↔
      ordered = true ∧ (available = false ∨ waits = true) := by
  unfold substream.inner_source_turn.InnerSourceTurn.of_elements
  cases ordered <;> cases available <;> cases waits <;> simp

/- Informal: `case Failure(ex) => failStage(ex)` has no condition (`StreamOfStreams.scala:204`). -/
theorem a_merge_never_waits_with_a_failure (available waits : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_failure false available waits = ok .AtOnce := by
  simp [substream.inner_source_turn.InnerSourceTurn.of_failure]

/- Informal: a concatenation asks the same question for a failure as for an element
(`FlattenConcat.scala:205,211`), so a failure overtakes no element and waits for no longer than one. -/
theorem a_concatenation_fails_exactly_when_it_would_emit (available waits : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_failure true available waits =
      substream.inner_source_turn.InnerSourceTurn.of_elements true available waits true := by
  unfold substream.inner_source_turn.InnerSourceTurn.of_failure
  unfold substream.inner_source_turn.InnerSourceTurn.of_elements
  cases available <;> cases waits <;> simp

/- Informal: both stages fail or enqueue, and no branch leaves the failure out (`StreamOfStreams.scala:204`,
`FlattenConcat.scala:210-215`). -/
theorem a_failure_is_never_dropped (ordered available waits : Bool) :
    substream.inner_source_turn.InnerSourceTurn.of_failure ordered available waits ≠ ok .Discarded := by
  unfold substream.inner_source_turn.InnerSourceTurn.of_failure
  cases ordered <;> cases available <;> cases waits <;> simp

end StreamDomain.Proofs.InnerSourceTurn
