import StreamDomain.Funs

/-!
The queue that `emit` builds behind the handler of an outlet, for every queue and every callback.

Line numbers refer to `stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala` of Apache
Pekko v2.0.0. `Heap` holds the two pointers of each `Emitting` handler, and `addFollowUp`, `dequeue` and
`dequeueHeadAndAddToTail` write them as Pekko does. `Holds` says which handlers the pointers lead to, and
where the tail stands among them. The theorems say that `FollowUpsTail` keeps track of that: how many
handlers stay, whether the added ones are reached, and where the tail is from then on.
-/

namespace StreamDomain.Proofs.EmitQueue

open Aeneas Aeneas.Std Result
open fraktor_stream_domain.lifecycle.follow_ups_tail

/-- GraphStage.scala:1280-1281. `followUps` and `followUpsTail` of every handler. -/
structure Heap where
  next : Nat → Option Nat
  tail : Nat → Nat

/-- An assignment to one handler. -/
def assign {α : Type} (field : Nat → α) (handler : Nat) (value : α) : Nat → α :=
  fun other => if other = handler then value else field other

/-- GraphStage.scala:1314-1321. -/
def addFollowUp (m : Heap) (this added : Nat) : Heap :=
  match m.next this with
  | none => { next := assign m.next this (some added), tail := assign m.tail this added }
  | some _ => { next := assign m.next (m.tail this) (some added), tail := assign m.tail this added }

/-- GraphStage.scala:1336-1340, where `first` is `followUps` of `this`. -/
def dequeue (m : Heap) (this first : Nat) : Heap :=
  { m with tail := assign m.tail first (m.tail this) }

/-- GraphStage.scala:1323-1329. The tail of `head` is not read again, as it has no follow-ups then. -/
def dequeueHeadAndAddToTail (m : Heap) (head first : Nat) : Heap :=
  let added := addFollowUp (dequeue m head first) first head
  { added with next := assign added.next head none }

/-- The handlers that `followUps` leads to, up to the one that has none. -/
def Chain (next : Nat → Option Nat) : List Nat → Prop
  | [] => True
  | [last] => next last = none
  | handler :: following :: rest => next handler = some following ∧ Chain next (following :: rest)

/-- `waiting` hangs behind `head`, and the tail of `head` is where `tail` says. It is only read when
something waits (GraphStage.scala:1315). -/
structure Holds (m : Heap) (head : Nat) (waiting : List Nat) (tail : FollowUpsTail) : Prop where
  chain : Chain m.next (head :: waiting)
  nodup : (head :: waiting).Nodup
  tail : waiting = [] ∨ match tail with
    | .Queued behind => ∃ before after,
        head :: waiting = before ++ m.tail head :: after ∧ after.length = behind.val
    | .Gone => m.tail head ∉ head :: waiting

theorem chain_assign_outside {next : Nat → Option Nat} {handler : Nat} {value : Option Nat}
    {handlers : List Nat} (outside : handler ∉ handlers) (chain : Chain next handlers) :
    Chain (assign next handler value) handlers := by
  induction handlers with
  | nil => trivial
  | cons first rest ih =>
    have other : first ≠ handler := fun same => outside (by simp [same])
    cases rest with
    | nil => simpa [Chain, assign, other] using chain
    | cons second rest =>
      refine ⟨by simpa [assign, other] using chain.1, ih (fun inside => outside ?_) chain.2⟩
      exact List.mem_cons_of_mem _ inside

/-- An assignment to a handler of a chain cuts off what follows it. -/
theorem chain_assign_inside {next : Nat → Option Nat} {handler added : Nat}
    {before after chained : List Nat} (nodup : (before ++ handler :: after).Nodup)
    (chain : Chain next (before ++ handler :: after)) (outside : handler ∉ added :: chained)
    (follows : Chain next (added :: chained)) :
    Chain (assign next handler (some added)) (before ++ handler :: added :: chained) := by
  induction before with
  | nil => exact ⟨by simp [assign], chain_assign_outside outside follows⟩
  | cons first before ih =>
    have other : first ≠ handler := by
      rintro rfl
      simp at nodup
    have rest := ih (List.nodup_cons.mp nodup).2
    cases before with
    | nil => exact ⟨by simpa [assign, other] using chain.1, rest chain.2⟩
    | cons second before => exact ⟨by simpa [assign, other] using chain.1, rest chain.2⟩

theorem saturating_sub_val (x y : Std.Usize) : (Std.core.num.Usize.saturating_sub x y).val = x.val - y.val := by
  have bound : x.val - y.val < 2 ^ Std.UScalarTy.Usize.numBits := Nat.lt_of_le_of_lt (Nat.sub_le _ _) x.hBounds
  simp only [Std.core.num.Usize.saturating_sub, Std.UScalar.saturating_sub, Std.UScalar.val, BitVec.toNat_ofNat]
  exact Nat.mod_eq_of_lt bound

/-- GraphStage.scala:1314-1321. `add` says what `addFollowUp` does to every queue. When nothing leads to the
added handlers, they are still a queue of their own (`:1292` left their first one in place). -/
theorem add_is_add_follow_up (m : Heap) (head added : Nat) (waiting chained : List Nat) (t : FollowUpsTail)
    (waits adds : Std.Usize) (hwaits : waiting.length = waits.val) (hadds : chained.length + 1 = adds.val)
    (queue : Holds m head waiting t) (chain : Chain m.next (added :: chained))
    (nodup : (added :: chained).Nodup)
    (fresh : ∀ handler ∈ added :: chained, handler ∉ head :: waiting ∧ (waiting = [] ∨ handler ≠ m.tail head)) :
    ∃ result, FollowUpsTail.add t waits adds = ok result ∧
      Holds (addFollowUp m head added) head
        (waiting.take result.kept.val ++ if result.joins then added :: chained else []) result.tail ∧
      (result.joins = false → Chain (addFollowUp m head added).next (added :: chained)) := by
  let behind := Std.core.num.Usize.saturating_sub adds 1#usize
  have behindVal : behind.val = chained.length := by
    have val := saturating_sub_val adds 1#usize
    simp only [behind, val]
    scalar_tac
  have fromAdded : ∀ {before : List Nat} {tail : Nat}, (before ++ [tail]).Nodup →
      (∀ handler ∈ before ++ [tail], handler ∈ head :: waiting) →
      (before ++ tail :: added :: chained).Nodup := by
    intro before tail part inside
    have : before ++ tail :: added :: chained = (before ++ [tail]) ++ (added :: chained) := by simp
    rw [this, List.nodup_append]
    refine ⟨part, nodup, ?_⟩
    rintro a ha b hb rfl
    exact (fresh a hb).1 (inside a ha)
  cases waiting with
  | nil =>
    have zero : waits = 0#usize := by scalar_tac
    have last : m.next head = none := queue.chain
    refine ⟨⟨0#usize, true, .Queued behind⟩, by simp [FollowUpsTail.add, behind, zero, Std.lift], ⟨?_, ?_, .inr ?_⟩, by simp⟩
    · have := chain_assign_inside (before := []) (after := []) (handler := head) (by simp) queue.chain
        (fun inside => (fresh head inside).1 (by simp)) chain
      simpa [addFollowUp, last] using this
    · simpa using fromAdded (before := []) (tail := head) (by simp) (by simp)
    · exact ⟨[head], chained, by simp [addFollowUp, last, assign], behindVal.symm⟩
  | cons first rest =>
    have nonzero : waits ≠ 0#usize := by
      rintro rfl
      simp at hwaits
    have linked : m.next head = some first := queue.chain.1
    cases t with
    | Queued cut =>
      obtain ⟨before, after, split, cutVal⟩ := queue.tail.resolve_left (by simp)
      have lengths := congrArg List.length split
      simp at lengths hwaits
      let kept := Std.core.num.Usize.saturating_sub waits cut
      have keeps : kept.val = before.length := by
        have val := saturating_sub_val waits cut
        simp only [kept, val]
        scalar_tac
      have prefix_ : head :: (first :: rest).take kept.val = before ++ [m.tail head] := by
        have := congrArg (List.take (before.length + 1)) split
        rw [List.take_length_add_append] at this
        simpa [keeps] using this
      have whole : head :: ((first :: rest).take kept.val ++ added :: chained) =
          before ++ m.tail head :: added :: chained := by
        rw [← List.cons_append, prefix_]
        simp
      refine ⟨⟨kept, true, .Queued behind⟩, by simp [FollowUpsTail.add, behind, kept, nonzero, Std.lift], ⟨?_, ?_, .inr ?_⟩, by simp⟩
      · simp only [ite_true, whole]
        simpa [addFollowUp, linked] using chain_assign_inside (split ▸ queue.nodup) (split ▸ queue.chain)
          (fun inside => (fresh _ inside).1 (by rw [split]; simp)) chain
      · simp only [ite_true, whole]
        refine fromAdded ?_ ?_
        · have := split ▸ queue.nodup
          exact this.sublist (by simp)
        · intro handler inside
          rw [split]
          simp at inside ⊢
          rcases inside with inside | inside <;> simp [inside]
      · refine ⟨head :: (first :: rest).take kept.val, chained, ?_, behindVal.symm⟩
        simp [addFollowUp, linked, assign]
    | Gone =>
      have gone : m.tail head ∉ head :: first :: rest := queue.tail.resolve_left (by simp)
      have all : (first :: rest).take waits.val = first :: rest := List.take_of_length_le (by simp [← hwaits])
      refine ⟨⟨waits, false, .Gone⟩, by simp [FollowUpsTail.add, nonzero, Std.lift], ⟨?_, ?_, .inr ?_⟩, fun _ => ?_⟩
      · simpa [addFollowUp, linked, all] using chain_assign_outside gone queue.chain
      · simpa [all] using queue.nodup
      · simp only [all]
        simpa [addFollowUp, linked, assign] using (fresh added (by simp)).1
      · simpa [addFollowUp, linked] using chain_assign_outside (fun inside => (fresh _ inside).2.resolve_left (by simp) rfl) chain

/-- GraphStage.scala:1336-1340. `dequeue` hands the tail of the head on to the first handler behind it. -/
theorem dequeue_is_dequeue (m : Heap) (head first : Nat) (rest : List Nat) (t : FollowUpsTail)
    (waits : Std.Usize) (hwaits : rest.length + 1 = waits.val) (queue : Holds m head (first :: rest) t) :
    ∃ handed, FollowUpsTail.dequeue t waits = ok handed ∧ Holds (dequeue m head first) first rest handed := by
  have chain : Chain (dequeue m head first).next (first :: rest) := queue.chain.2
  have nodup : (first :: rest).Nodup := (List.nodup_cons.mp queue.nodup).2
  have tail : (dequeue m head first).tail first = m.tail head := by simp [dequeue, assign]
  cases t with
  | Queued cut =>
    obtain ⟨before, after, split, cutVal⟩ := queue.tail.resolve_left (by simp)
    have lengths := congrArg List.length split
    simp at lengths
    cases before with
    | nil =>
      have last : ¬ cut < waits := by simp at lengths; scalar_tac
      simp at split
      refine ⟨.Gone, by simp [FollowUpsTail.dequeue, last], chain, nodup, .inr ?_⟩
      simp only [tail, ← split.1]
      exact (List.nodup_cons.mp queue.nodup).1
    | cons _ before =>
      have some : cut < waits := by simp at lengths; scalar_tac
      simp only [List.cons_append, List.cons.injEq] at split
      refine ⟨.Queued cut, by simp [FollowUpsTail.dequeue, some], chain, nodup, .inr ?_⟩
      exact ⟨before, after, by rw [tail]; exact split.2, cutVal⟩
  | Gone =>
    refine ⟨_, rfl, chain, nodup, .inr ?_⟩
    simp only [tail]
    exact fun inside => queue.tail.resolve_left (by simp) (List.mem_cons_of_mem _ inside)

/-- GraphStage.scala:1296-1300, 1323-1329. A completion at the head that handlers wait behind: `dequeue`
and `add` say which of them it lets pass, and whether it is reached after them. -/
theorem dequeue_and_add_move_the_head (m : Heap) (head first : Nat) (rest : List Nat) (t : FollowUpsTail)
    (waits left : Std.Usize) (hwaits : rest.length + 1 = waits.val) (hleft : rest.length = left.val)
    (queue : Holds m head (first :: rest) t) :
    ∃ handed result, FollowUpsTail.dequeue t waits = ok handed ∧
      FollowUpsTail.add handed left 1#usize = ok result ∧
      Holds (dequeueHeadAndAddToTail m head first) first
        (rest.take result.kept.val ++ if result.joins then [head] else []) result.tail := by
  obtain ⟨handed, eq, holds⟩ := dequeue_is_dequeue m head first rest t waits hwaits queue
  have outside : head ∉ first :: rest := (List.nodup_cons.mp queue.nodup).1
  -- Without its own follow-ups the head is a new handler, as in `addFollowUp`.
  let bare : Heap := { dequeue m head first with next := assign m.next head none }
  have bareHolds : Holds bare first rest handed :=
    ⟨chain_assign_outside outside holds.chain, holds.nodup, holds.tail⟩
  by_cases self : (dequeue m head first).tail first = head ∧ rest ≠ []
  · -- The head was its own tail, so nothing leads to it any more.
    have gone : handed = .Gone := by
      cases handed with
      | Gone => rfl
      | Queued =>
        obtain ⟨before, after, split, _⟩ := holds.tail.resolve_left self.2
        exact absurd (by rw [split, self.1]; simp) outside
    obtain ⟨second, rest, rfl⟩ := List.exists_cons_of_ne_nil self.2
    have nonzero : left ≠ 0#usize := by
      rintro rfl
      simp at hleft
    have linked : (dequeue m head first).next first = some second := holds.chain.1
    have all : (second :: rest).take left.val = second :: rest := List.take_of_length_le (by simp [← hleft])
    refine ⟨handed, ⟨left, false, .Gone⟩, eq, by simp [gone, FollowUpsTail.add, nonzero, Std.lift], ?_, ?_, .inr ?_⟩
    · have := chain_assign_outside (value := none) outside
        (chain_assign_outside (value := some head) outside holds.chain)
      simpa [dequeueHeadAndAddToTail, addFollowUp, linked, self.1, all] using this
    · simpa [all] using holds.nodup
    · simp only [all]
      simpa [dequeueHeadAndAddToTail, addFollowUp, linked, assign] using outside
  · have fresh : ∀ handler ∈ [head], handler ∉ first :: rest ∧ (rest = [] ∨ handler ≠ bare.tail first) := by
      simp only [List.mem_singleton, forall_eq]
      refine ⟨outside, ?_⟩
      by_cases empty : rest = []
      · exact .inl empty
      · exact .inr fun same => self ⟨same.symm, empty⟩
    obtain ⟨result, added, moved, _⟩ := add_is_add_follow_up bare first head rest [] handed left 1#usize
      hleft (by simp) bareHolds (by simp [Chain, bare, assign]) (by simp) fresh
    refine ⟨handed, result, eq, added, ?_⟩
    have same : dequeueHeadAndAddToTail m head first = addFollowUp bare first head := by
      have apart : first ≠ head := fun same => outside (by simp [same])
      cases rest with
      | nil =>
        have last : m.next first = none := queue.chain.2
        simp only [dequeueHeadAndAddToTail, addFollowUp, dequeue, bare, assign, apart, last, ite_false]
        congr 1
        funext handler
        by_cases h : handler = head <;> by_cases f : handler = first <;> simp_all [assign]
      | cons second rest =>
        have linked : m.next first = some second := queue.chain.2.1
        have elsewhere : m.tail head ≠ head := by
          intro same
          exact self ⟨by simp [dequeue, assign, same], by simp⟩
        simp only [dequeueHeadAndAddToTail, addFollowUp, dequeue, bare, assign, apart, linked, ite_false, ite_true]
        congr 1
        funext handler
        by_cases h : handler = head <;> by_cases f : handler = m.tail head <;> simp_all [assign]
    rw [same]
    exact moved

end StreamDomain.Proofs.EmitQueue
