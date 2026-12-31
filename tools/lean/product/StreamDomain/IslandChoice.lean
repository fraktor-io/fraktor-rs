import StreamDomain.Funs

/-
The tag of the island around a builder, proved for every type of tags and for every order in which a user asks for
islands and replaces attributes.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `the_first_tag_stays` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `theFirstTagStays`, `inIsland`, `withAttributes` |
| `an_asynchronous_builder_has_an_island` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `anAsyncSourceHasAnIsland` |
| `no_request_makes_no_island` | `crates/stream/kernel/specs/interface/source_finders_contract.qnt` | `withAttributes` |

Line numbers refer to `stream/src/main/scala/org/apache/pekko/stream/impl/TraversalBuilder.scala` of Apache Pekko
v2.0.0.
-/

namespace StreamDomain.Proofs.IslandChoice

open Aeneas Aeneas.Std Result fraktor_stream_domain

/-- What a user does to a builder: `makeIsland(tag)` (:549-552) or `setAttributes` (:478-481). -/
inductive Change (T : Type) where
  | makeIsland (tag : T)
  | setAttributes (isAsync : Bool)

/-- The tag that a change asks for. `setAttributes` asks for `GraphStageTag` if `isAsync` holds (:479), and for none
otherwise (:480). -/
def request {T : Type} (stages : T) : Change T → Option T
  | .makeIsland tag => some tag
  | .setAttributes true => some stages
  | .setAttributes false => none

/-- The tag of a builder that had the tag `held`, after the changes. -/
def tagAfter {T : Type} (stages : T) : Option T → List (Change T) → Result (Option T)
  | held, [] => ok held
  | held, .makeIsland tag :: rest => do
    let first ← traversal.island_choice.IslandChoice.first held tag
    tagAfter stages (some first) rest
  | held, .setAttributes isAsync :: rest => do
    let next ← traversal.island_choice.IslandChoice.with_attributes held isAsync stages
    tagAfter stages next rest

/- Informal: a second island around the first one would be empty, so `makeIsland` leaves a builder that has a tag as it
is (:605-609, 1189-1194, 1419-1425). The tag is the one that the builder had, or else the first one that was asked for.
Induction on the changes. -/
theorem the_first_tag_stays {T : Type} (stages : T) (held : Option T) (changes : List (Change T)) :
    tagAfter stages held changes = ok (held.or (changes.filterMap (request stages)).head?) := by
  induction changes generalizing held with
  | nil => cases held <;> simp [tagAfter]
  | cons change rest ih =>
    cases change with
    | makeIsland tag =>
      cases held <;> simp [tagAfter, traversal.island_choice.IslandChoice.first, ih, request]
    | setAttributes isAsync =>
      cases isAsync <;> cases held <;>
        simp [tagAfter, traversal.island_choice.IslandChoice.with_attributes,
          traversal.island_choice.IslandChoice.first, ih, request, List.findSome?_cons]

/- Informal: asynchronous attributes always leave the builder in an island (:479), also when other attributes replace
them later (:853-859). -/
theorem an_asynchronous_builder_has_an_island {T : Type} (stages : T) (held : Option T) (changes : List (Change T))
    (asked : .setAttributes true ∈ changes) : ∃ tag, tagAfter stages held changes = ok (some tag) := by
  rw [the_first_tag_stays]
  cases held with
  | some tag => exact ⟨tag, by simp⟩
  | none =>
    have requested : stages ∈ changes.filterMap (request stages) :=
      List.mem_filterMap.mpr ⟨_, asked, rfl⟩
    cases tags : changes.filterMap (request stages) with
    | nil => simp [tags] at requested
    | cons tag _ => exact ⟨tag, by simp⟩

/- Informal: a builder has no island as long as nobody asks for one (:480). -/
theorem no_request_makes_no_island {T : Type} (stages : T) (changes : List (Change T)) :
    tagAfter stages none changes = ok none ↔ ∀ change ∈ changes, request stages change = none := by
  simp [the_first_tag_stays]

end StreamDomain.Proofs.IslandChoice
