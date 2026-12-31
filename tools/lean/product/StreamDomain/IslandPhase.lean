import StreamDomain.Funs

/-
Which island tags have a phase, proved for every name of a tag.

In Apache Pekko v2.0.0 the traversal carries the tag of an island (`TraversalBuilder.scala:198`). The materializer
looks its phase up with `phases(tag)` when it enters the island (`PhasedFusingActorMaterializer.scala:176,248`), and
the lookup fails for a tag that is no key of the map. The tag of an island of stages is `GraphStageTag`, and its
phase is `DefaultPhase` (`PhasedFusingActorMaterializer.scala:110,708`).
-/

namespace StreamDomain.Proofs.IslandPhase

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Phase := traversal.island_phase.IslandPhase

/-- The name of the Pekko object `GraphStageTag` (`PhasedFusingActorMaterializer.scala:708`). -/
def graphStageTag : Slice U8 := toStr "GraphStageTag"

/- Informal: the bytes in the Rust code spell the name of the Pekko object. -/
theorem the_key_is_the_pekko_name : traversal.island_phase.IslandPhase.GRAPH_STAGE_TAG = graphStageTag := by
  decide +kernel

/- Informal: `phases(tag)` answers for every tag (`PhasedFusingActorMaterializer.scala:248`). It finds the phase of an
island of stages for `GraphStageTag` and for no other tag (`:110`), and it finds nothing for exactly the others. -/
theorem lookup_answers_for_every_tag (tag : Slice U8) :
    ∃ found : Option Phase, traversal.island_phase.IslandPhase.of_tag tag = ok found ∧
      (found = some .GraphStage ↔ tag = graphStageTag) ∧ (found = none ↔ tag ≠ graphStageTag) := by
  have compared := core.slice.cmp.PartialEqSlice.eq_homo_spec core.cmp.PartialEqU8 tag
    traversal.island_phase.IslandPhase.GRAPH_STAGE_TAG (by intro x y; simp)
  rw [the_key_is_the_pekko_name] at compared
  unfold traversal.island_phase.IslandPhase.of_tag
  rw [the_key_is_the_pekko_name]
  cases same : core.slice.cmp.PartialEqSlice.eq core.cmp.PartialEqU8 tag graphStageTag with
  | ret equal =>
    rw [same] at compared
    have equal_iff := (WP.spec_ok equal).mp compared
    cases equal <;> simp_all
  | vis e k => rw [same] at compared; exact absurd compared (by simp)
  | div => rw [same] at compared; exact absurd compared (by simp)

/- Informal: an island of stages is never refused (`PhasedFusingActorMaterializer.scala:110`). -/
theorem an_island_of_stages_has_its_phase :
    traversal.island_phase.IslandPhase.of_tag graphStageTag = ok (some .GraphStage) := by
  obtain ⟨found, answer, selected, _⟩ := lookup_answers_for_every_tag graphStageTag
  rw [answer, selected.mpr rfl]

/- Informal: every other tag is refused, whatever its name is (`PhasedFusingActorMaterializer.scala:248`). -/
theorem every_other_tag_has_no_phase (tag : Slice U8) (other : tag ≠ graphStageTag) :
    traversal.island_phase.IslandPhase.of_tag tag = ok none := by
  obtain ⟨found, answer, _, refused⟩ := lookup_answers_for_every_tag tag
  rw [answer, refused.mpr other]

end StreamDomain.Proofs.IslandPhase
