import StreamDomain.Funs

/-!
The queue that `emit` builds behind the handler of an outlet, for every queue and every callback.

Line numbers refer to `stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala` of Apache
Pekko v2.0.0. A queue is the linked list of `followUps` that starts at the handler, as a list, together
with the position of `followUpsTail` in it (`:1278-1382`). `follow_ups_kept_is_what_the_queue_emits` says
that `EmittingLifecycleState.follow_ups_kept` gives the number of elements that this list still emits.
-/

namespace StreamDomain.Proofs.EmitQueue

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.lifecycle.emitting_lifecycle_state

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

end StreamDomain.Proofs.EmitQueue
