import StreamDomain.Funs

/-
Which stage of a source the finders of `TraversalBuilder` show, proved for every kind of stage, with and without
asynchronous attributes, alone and with something else in the source. Also the stage of a source of ready elements,
proved for every number of them.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `a_found_stage_stands_alone` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `aFoundStageStandsAlone`, `isBare` |
| `a_bare_stage_is_found` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `aBareStageIsFound`, `isBare` |
| `only_a_value_is_presented` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `onlyAValueIsPresented`, `presentedBy` |
| `a_single_is_presented_too` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `aSingleIsPresentedToo`, `findsSingle` |
| `the_number_of_elements_selects_the_stage` | none | `Source.scala:437-445` |

Line numbers without a file refer to `stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala` of
Apache Pekko v2.0.0.
-/

namespace StreamDomain.Proofs.SourceFinder

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Kind := traversal.source_stage_kind.SourceStageKind

/-- What `getSingleSource` answers for a source with a stage of this kind (:359-389). -/
def findsSingle (isAsync standsAlone : Bool) (kind : Kind) : Result Bool := do
  let finder ← traversal.source_finder.SourceFinder.new isAsync standsAlone
  traversal.source_finder.SourceFinder.finds_single finder kind

/-- What `getValuePresentedSource` answers for a source with a stage of this kind (:396-433). -/
def findsPresented (isAsync standsAlone : Bool) (kind : Kind) : Result Bool := do
  let finder ← traversal.source_finder.SourceFinder.new isAsync standsAlone
  traversal.source_finder.SourceFinder.finds_presented finder kind

attribute [local simp] findsSingle findsPresented traversal.source_finder.SourceFinder.new
  traversal.source_finder.SourceFinder.finds_single traversal.source_finder.SourceFinder.finds_presented
  traversal.source_finder.SourceFinder.is_open

/- Informal: both finders answer for every source, whatever is in it. -/
theorem every_source_gets_an_answer (isAsync standsAlone : Bool) (kind : Kind) :
    (∃ found, findsSingle isAsync standsAlone kind = ok found) ∧
      ∃ found, findsPresented isAsync standsAlone kind = ok found := by
  cases isAsync <;> cases standsAlone <;> cases kind <;> simp

/- Informal: a stage is found only if the attributes are not asynchronous (:374, 418) and the builder holds that stage
and nothing else: with another materialized value `traversalSoFar` is not empty (:377-378, 421-422), and with another
stage it is no `MaterializeAtomic` (:380-383, 424-427). -/
theorem a_found_stage_stands_alone (isAsync standsAlone : Bool) (kind : Kind)
    (found : findsSingle isAsync standsAlone kind = ok true ∨ findsPresented isAsync standsAlone kind = ok true) :
    standsAlone = true ∧ isAsync = false := by
  cases isAsync <;> cases standsAlone <;> cases kind <;> simp_all

/- Informal: `getValuePresentedSource` finds each stage that shows its elements when nothing hides it (:398-433). -/
theorem a_bare_stage_is_found (kind : Kind) (shows : kind ≠ .Other) : findsPresented false true kind = ok true := by
  cases kind <;> simp_all

/- Informal: a stage that is no `ValuePresentedSource` and not `EmptySource` is never presented (:398-402, 409). -/
theorem only_a_value_is_presented (isAsync standsAlone : Bool) :
    findsPresented isAsync standsAlone .Other = ok false := by
  cases isAsync <;> cases standsAlone <;> simp

/- Informal: `getSingleSource` finds a `SingleSource` (:363-366) exactly when `getValuePresentedSource` finds it, and it
finds no other kind. -/
theorem a_single_is_presented_too (isAsync standsAlone : Bool) (kind : Kind) :
    findsSingle isAsync standsAlone kind = ok true ↔
      findsPresented isAsync standsAlone kind = ok true ∧ kind = .Single := by
  cases isAsync <;> cases standsAlone <;> cases kind <;> simp

/- Informal: `Source(seq)` is `empty` for no element, `single` for one, and an `IterableSource` for more
(`Source.scala:437-445`). -/
theorem the_number_of_elements_selects_the_stage (count : Usize) :
    ∃ kind, traversal.source_stage_kind.SourceStageKind.of_element_count count = ok kind ∧
      (kind = .Empty ↔ count.val = 0) ∧ (kind = .Single ↔ count.val = 1) ∧ (kind = .Iterable ↔ 1 < count.val) := by
  unfold traversal.source_stage_kind.SourceStageKind.of_element_count
  rcases size : count.val with _ | _ | rest <;> simp

end StreamDomain.Proofs.SourceFinder
