/-
The decisions of `MergePreferred` over every count and every queue, for the definitions
`preferredArrived`, `preferredEmitted`, `firstArrived`, `secondariesEmitted` and `keepsOnlyOne` of
crates/stream/kernel/specs/interface/merge_preferred_contract.qnt.
Line numbers refer to stream/src/main/scala/org/apache/pekko/stream/scaladsl/Graph.scala and
stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala of Apache Pekko v2.0.0.
-/
import MergePreferred.Funs

namespace MergePreferred.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.graph_ops.merge_preferred.after_preferred
open fraktor_stream_domain.graph_ops.merge_preferred.preferred_emissions
open fraktor_stream_domain.lifecycle.emitting_lifecycle_state

/-- Graph.scala:262. -/
def maxEmitting : Nat := 2

theorem one_more (n : U32) (h : n.val < U32.max) : ∃ m, n + 1#u32 = ok m ∧ m.val = n.val + 1 := by
  have spec : n + 1#u32 ⦃ m => m.val = n.val + 1 ⦄ := by
    step as ⟨ m, hm ⟩
    exact hm
  cases sum : n + 1#u32 <;> simp_all

theorem one_less (n : U32) (h : 0 < n.val) : ∃ m, n - 1#u32 = ok m ∧ m.val = n.val - 1 := by
  have spec : n - 1#u32 ⦃ m => m.val = n.val - 1 ⦄ := by
    step as ⟨ m, hm ⟩
    scalar_tac
  cases difference : n - 1#u32 <;> simp_all

/-- Graph.scala:269-274. A preferred element is blocked exactly when two of them are being emitted,
and otherwise it counts as one more. -/
theorem start_follows_the_limit (s : PreferredEmissions) :
    (s.emitting.val < maxEmitting →
      ∃ s', PreferredEmissions.start s = ok (some s') ∧ s'.emitting.val = s.emitting.val + 1) ∧
    (maxEmitting ≤ s.emitting.val → PreferredEmissions.start s = ok none) := by
  unfold PreferredEmissions.start PreferredEmissions.MAX_EMITTING maxEmitting
  constructor
  · intro h
    have hlt : s.emitting < 2#u32 := by scalar_tac
    simp only [hlt, ↓reduceIte]
    have ⟨i, hi, hv⟩ := one_more s.emitting (by scalar_tac)
    exact ⟨⟨i⟩, by simp [hi], hv⟩
  · intro h
    have hge : ¬ s.emitting < 2#u32 := by scalar_tac
    simp [hge]

/-- Graph.scala:279-283. The next preferred element goes first, and the secondary inputs have their
turn exactly when no preferred element is left. -/
theorem emitted_chooses_the_next_input (s : PreferredEmissions) (available : Bool) :
    ∃ s', PreferredEmissions.on_emitted s available =
        ok (s', if available then .EmitPreferred
          else if s.emitting.val ≤ 1 then .EmitSecondary else .Wait) ∧
      s'.emitting.val = s.emitting.val - 1 := by
  unfold PreferredEmissions.on_emitted
  by_cases h : s.emitting = 0#u32
  · cases available <;> simp [h]
  · have ⟨i, hi, hv⟩ := one_less s.emitting (by scalar_tac)
    refine ⟨⟨i⟩, ?_, by scalar_tac⟩
    by_cases hz : i = 0#u32
    · have : s.emitting.val ≤ 1 := by scalar_tac
      cases available <;> simp_all
    · have : ¬ s.emitting.val ≤ 1 := by scalar_tac
      cases available <;> simp_all

/-- Graph.scala:302-307. A secondary element is blocked exactly while a preferred one is being
emitted. -/
theorem secondary_is_blocked_iff_a_preferred_is_emitting (s : PreferredEmissions) :
    PreferredEmissions.blocks_secondary s = ok (decide (0 < s.emitting.val)) := by
  simp [PreferredEmissions.blocks_secondary]

/-- The counts that the stage can reach once it took `taken` preferred elements from the input and
the receiver got `sent` of them (Graph.scala:273-283). -/
inductive Reaches : PreferredEmissions → Nat → Nat → Prop
  | new {s} (h : PreferredEmissions.new = ok s) : Reaches s 0 0
  | start {s s' taken sent} (r : Reaches s taken sent)
      (h : PreferredEmissions.start s = ok (some s')) : Reaches s' (taken + 1) sent
  | emitted {s s' next taken sent available} (r : Reaches s taken sent) (waits : sent < taken)
      (h : PreferredEmissions.on_emitted s available = ok (s', next)) : Reaches s' taken (sent + 1)

/-- Graph.scala:256-283. The count is the number of preferred elements that wait, at most two. -/
theorem count_is_the_waiting_preferred_elements {s : PreferredEmissions} {taken sent : Nat}
    (r : Reaches s taken sent) : s.emitting.val + sent = taken ∧ s.emitting.val ≤ maxEmitting := by
  induction r with
  | new h =>
    simp only [PreferredEmissions.new, ok.injEq] at h
    subst h
    simp
  | @start s s' taken sent _ h ih =>
    by_cases hlt : s.emitting.val < maxEmitting
    · obtain ⟨t, ht, hv⟩ := (start_follows_the_limit s).1 hlt
      rw [ht] at h
      simp only [ok.injEq, Option.some.injEq] at h
      subst h
      scalar_tac
    · rw [(start_follows_the_limit s).2 (Nat.le_of_not_lt hlt)] at h
      simp at h
  | @emitted s s' next taken sent available _ waits h ih =>
    obtain ⟨t, ht, hv⟩ := emitted_chooses_the_next_input s available
    rw [ht] at h
    simp only [ok.injEq, Prod.mk.injEq] at h
    obtain ⟨h, _⟩ := h
    subst h
    scalar_tac

/-- Graph.scala:281-282. The secondary inputs get their turn only once the receiver has every preferred
element that the stage took, and no other waits at the input. -/
theorem secondary_goes_only_after_every_preferred {s s' : PreferredEmissions} {taken sent : Nat}
    {available : Bool} (r : Reaches s taken sent) (waits : sent < taken)
    (h : PreferredEmissions.on_emitted s available = ok (s', .EmitSecondary)) :
    sent + 1 = taken ∧ available = false := by
  have ⟨count, _⟩ := count_is_the_waiting_preferred_elements r
  obtain ⟨t, ht, _⟩ := emitted_chooses_the_next_input s available
  rw [ht] at h
  cases available
  · by_cases hle : s.emitting.val ≤ 1
    · exact ⟨by scalar_tac, rfl⟩
    · simp [hle] at h
  · simp at h

/-! The queue of `emit` (GraphStage.scala:1278-1382): the linked list that starts at the handler of the
outlet, as a list, with the position of `followUpsTail` in it. -/

/-- GraphStage.scala:1345-1382. -/
inductive Node
  | element (value : Nat)
  | completion

/-- GraphStage.scala:1314-1321. The first follow-up hangs behind the only node. Any other one replaces
what hangs behind `followUpsTail`, and becomes the tail even if a chain hangs behind it. -/
def addFollowUp (nodes : List Node) (tail : Nat) (added : List Node) : List Node × Nat :=
  if nodes.length = 1 then (nodes ++ added, 1) else (nodes.take (tail + 1) ++ added, tail + 1)

/-- GraphStage.scala:1286-1312, 1323-1340. What the receiver gets from a queue when nothing more is
emitted: `dequeue` hands the tail on, and `dequeueHeadAndAddToTail` moves a completion that has nodes
behind it. -/
inductive Emits : List Node → Nat → List Nat → Prop
  | nothing {tail} : Emits [] tail []
  | element {value rest tail out} (h : Emits rest (tail - 1) out) :
      Emits (.element value :: rest) tail (value :: out)
  | complete {tail} : Emits [.completion] tail []
  | move {next rest tail out}
      (h : Emits (addFollowUp (next :: rest) (tail - 1) [.completion]).1
        (addFollowUp (next :: rest) (tail - 1) [.completion]).2 out) :
      Emits (.completion :: next :: rest) tail out

/-- A queue has one outcome. -/
theorem emits_unique {nodes : List Node} {tail : Nat} {a b : List Nat} (ha : Emits nodes tail a)
    (hb : Emits nodes tail b) : a = b := by
  induction ha generalizing b with
  | nothing => cases hb; rfl
  | element _ ih => cases hb with | element h => rw [ih h]
  | complete => cases hb; rfl
  | move _ ih => cases hb with | move h => exact ih h

/-- The nodes of some elements. -/
def elements (values : List Nat) : List Node := values.map .element

/-- The nodes behind the emitted one: elements, and the completion between them once the stage has
completed. -/
def waiting (completes : Bool) (before behind : List Nat) : List Node :=
  elements before ++ (if completes then [.completion] else []) ++ elements behind

/-- GraphStage.scala:1283-1299. The callback of the emitted `head` has emitted `added`, which now hangs
behind what waits, and `head` leaves the queue. -/
def followedUp (head : Nat) (nodes : List Node) (added : List Nat) : List Node × Nat :=
  let queue := .element head :: nodes
  let after := if added = [] then (queue, nodes.length)
    else addFollowUp queue nodes.length (elements added)
  (after.1.tail, after.2 - 1)

theorem emits_elements (values : List Nat) (tail : Nat) : Emits (elements values) tail values := by
  induction values generalizing tail with
  | nil => exact .nothing
  | cons _ _ ih => exact .element (ih _)

theorem emits_after_elements {rest : List Node} {out : List Nat} (values : List Nat) {tail : Nat}
    (h : Emits rest tail out) : Emits (elements values ++ rest) (values.length + tail) (values ++ out) := by
  induction values with
  | nil => simpa [elements] using h
  | cons _ values ih =>
    refine .element ?_
    have : (values.length + 1 + tail) - 1 = values.length + tail := by simp +arith
    simpa [elements, this] using ih

theorem emits_elements_then_completion (values : List Nat) (tail : Nat) :
    Emits (elements values ++ [.completion]) tail values := by
  induction values generalizing tail with
  | nil => exact .complete
  | cons _ _ ih => exact .element (ih _)

/-- The completion moves behind the tail, and what hung there is gone. -/
theorem emits_moved_completion (values : List Nat) (tail : Nat) (h : values = [] ∨ 0 < tail) :
    Emits (.completion :: elements values) tail (values.take tail) := by
  cases values with
  | nil => simpa [elements] using Emits.complete
  | cons next rest =>
    obtain ⟨last, rfl⟩ : ∃ last, tail = last + 1 := ⟨tail - 1, by simp_all; scalar_tac⟩
    refine .move ?_
    have moved : (addFollowUp (elements (next :: rest)) last [.completion]).1 =
        elements ((next :: rest).take (last + 1)) ++ [.completion] := by
      unfold addFollowUp
      split
      · rename_i single
        have : rest = [] := by simpa [elements] using single
        subst this
        simp [elements]
      · simp [elements, List.map_take]
    have := emits_elements_then_completion ((next :: rest).take (last + 1))
      (addFollowUp (elements (next :: rest)) last [.completion]).2
    rw [← moved] at this
    simpa [elements] using this

theorem emits_plain_follow_up (head : Nat) (values added : List Nat) :
    Emits (followedUp head (elements values) added).1 (followedUp head (elements values) added).2
      (values ++ added) := by
  have nodes : (followedUp head (elements values) added).1 = elements (values ++ added) := by
    unfold followedUp addFollowUp
    by_cases h : added = []
    · simp [h]
    · cases values <;> simp [h, elements]
  rw [nodes]
  exact emits_elements _ _

theorem emits_completing_follow_up (head : Nat) (before behind added : List Nat) :
    Emits (followedUp head (waiting true before behind) added).1
      (followedUp head (waiting true before behind) added).2
      (before ++ (behind ++ added.take 1)) := by
  have split : ∀ values, waiting true before values =
      elements before ++ .completion :: elements values := by simp [waiting]
  by_cases h : added = []
  · subst h
    have rest := emits_moved_completion behind behind.length
      (by cases behind <;> simp)
    have := emits_after_elements before rest
    simpa [followedUp, split, elements, Nat.add_assoc] using this
  · have whole : (elements before ++ .completion :: elements behind).take
        (before.length + (behind.length + 1)) = elements before ++ .completion :: elements behind :=
      List.take_of_length_le (by simp [elements])
    have nodes : (followedUp head (waiting true before behind) added).1 =
        elements before ++ .completion :: elements (behind ++ added) := by
      unfold followedUp addFollowUp
      simp only [elements] at whole
      simp [h, split, elements, whole]
    have tail : (followedUp head (waiting true before behind) added).2 =
        before.length + (behind.length + 1) := by
      unfold followedUp addFollowUp
      simp [h, split, elements]
    have kept : (behind ++ added).take (behind.length + 1) = behind ++ added.take 1 :=
      List.take_length_add_append 1
    rw [nodes, tail, ← kept]
    exact emits_after_elements before (emits_moved_completion _ _ (.inr (Nat.succ_pos _)))

/-- GraphStage.scala:1283-1343. Wherever the completion stands in the queue, the receiver gets the
elements that waited and as many of the added ones as `follow_ups_kept` says. -/
theorem follow_ups_kept_is_what_the_queue_emits (s : EmittingLifecycleState) (count : Std.Usize)
    (head : Nat) (before behind added : List Nat) (h : added.length = count.val) :
    ∃ kept, EmittingLifecycleState.follow_ups_kept s count = ok kept ∧
      Emits (followedUp head (waiting s.deferred_complete before behind) added).1
        (followedUp head (waiting s.deferred_complete before behind) added).2
        (before ++ behind ++ added.take kept.val) := by
  cases s with | mk pending completes closed failed =>
  cases completes
  · refine ⟨count, by simp [EmittingLifecycleState.follow_ups_kept], ?_⟩
    have := emits_plain_follow_up head (before ++ behind) added
    simpa [waiting, elements, ← h] using this
  · have emits := emits_completing_follow_up head before behind added
    by_cases many : count > 1#usize
    · refine ⟨1#usize, by simp [EmittingLifecycleState.follow_ups_kept, many], ?_⟩
      simpa using emits
    · refine ⟨count, by simp [EmittingLifecycleState.follow_ups_kept, many], ?_⟩
      have few : added.length ≤ 1 := by rw [h]; scalar_tac
      rw [← h, List.take_length]
      rw [List.take_of_length_le few] at emits
      simpa using emits

end MergePreferred.Proofs
