import DnsRequestIds.Generated
import DnsRequestIds.Spec
/-
Proofs about the extracted reservation of the ids of the DNS questions in `fraktor-actor-domain`.

Source: `crates/actor/kernel/specs/interface/dns_request_ids_contract.qnt`, the helpers `withNewId`,
`withAnswer`, `withDuplicate`, `withFailure` and `withDropped` and the invariants `waitingIdsAreReserved`,
`waitingIdsDiffer` and `drawsAreBounded`. Every theorem holds for every id, negative ones included.

Outline: the ids are bits in 2048 words of 32 bits. The unsigned value of an id splits into its word and its
bit, and no two ids share both.
-/

namespace DnsRequestIds.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain DnsRequestIds.Spec
open dns.request_ids.id_draws dns.request_ids.question_outcome dns.request_ids.question_step
open dns.request_ids.reserved_ids

/-- The unsigned value of an id. -/
def place (id : Int) : Nat := (id % 65536).toNat

/-- There is a word for every id. -/
def HasWords (ids : ReservedIds) : Prop := ids.words.length = 2048

/-- The ids that are reserved. -/
def reservedOf (ids : ReservedIds) : Reserved := fun id =>
  (ids.words.val[place id / 32]?.map (fun word => word.val.testBit (place id % 32))) = some true

theorem place_lt (id : Int) : place id < 65536 := by
  unfold place
  scalar_tac

/-- Two `Short`s with the same unsigned value are the same. -/
theorem place_injective (x y : I16) (h : place x.val = place y.val) : x.val = y.val := by
  unfold place at h
  have hx := x.hBounds
  have hy := y.hBounds
  scalar_tac

theorem unsigned_val (id : I16) : (IScalar.hcast .U16 id : U16).val = place id.val := by
  rw [IScalar.hcast_val_eq]
  rfl

theorem word_of_spec (id : I16) :
    ReservedIds.word_of id ⦃ word => word.val = place id.val / 32 ⦄ := by
  unfold ReservedIds.word_of
  simp only [lift, bind_ok]
  have hCast : (UScalar.cast .Usize (IScalar.hcast .U16 id : U16)).val = place id.val := by
    rw [← unsigned_val id]
    simp
  have h32 : IDS_PER_WORD.val = 32 := by simp [IDS_PER_WORD]
  apply WP.spec_mono (Usize.div_spec _ (by rw [h32]; decide))
  intro word hWord
  rw [hWord, hCast, h32]

theorem bit_of_spec (id : I16) :
    ReservedIds.bit_of id ⦃ bit => bit.val = 2 ^ (place id.val % 32) ⦄ := by
  unfold ReservedIds.bit_of
  simp only [lift, bind_ok]
  have hCast : (UScalar.cast .Usize (IScalar.hcast .U16 id : U16)).val = place id.val := by
    rw [← unsigned_val id]
    simp
  have h32 : IDS_PER_WORD.val = 32 := by simp [IDS_PER_WORD]
  apply WP.spec_bind (Usize.rem_spec _ (by rw [h32]; decide))
  intro rest hRest
  rw [hCast, h32] at hRest
  have hLt : place id.val % 32 < 32 := Nat.mod_lt _ (by decide)
  apply WP.spec_mono (U32.ShiftLeft_spec 1#u32 rest (by rw [hRest]; exact hLt))
  rintro bit ⟨hBit, -⟩
  rw [hBit, hRest]
  have hPow : 2 ^ (place id.val % 32) < 2 ^ 32 := Nat.pow_lt_pow_right (by decide) hLt
  have hSize : U32.size = 2 ^ 32 := by simp [U32.size, U32.numBits]
  have hOne : (1#u32 : U32).val = 1 := rfl
  rw [hSize, Nat.shiftLeft_eq, hOne, Nat.one_mul]
  exact Nat.mod_eq_of_lt hPow

/-- The one bit of an id, looked at bit by bit. -/
theorem getLsbD_bit {bit : U32} {b : Nat} (hBit : bit.val = 2 ^ b) (k : Nat) :
    bit.bv.getLsbD k = decide (b = k) := by
  rw [← BitVec.testBit_toNat]
  change bit.val.testBit k = _
  rw [hBit, Nat.testBit_two_pow]

theorem word_lt {ids : ReservedIds} (hWords : HasWords ids) (id : I16) :
    place id.val / 32 < ids.words.length := by
  rw [hWords]
  exact Nat.div_lt_of_lt_mul (place_lt id.val)

/-- What `reservedOf` says about an id once its word is known. -/
theorem reservedOf_iff {ids : ReservedIds} {id : Int} (hLt : place id / 32 < ids.words.val.length) :
    reservedOf ids id ↔ ids.words.val[place id / 32].bv.getLsbD (place id % 32) = true := by
  unfold reservedOf
  rw [List.getElem?_eq_getElem hLt, Option.map_some, Option.some.injEq, ← BitVec.testBit_toNat]
  rfl

/-- `Set.empty`: at first no id is reserved (`:234`). -/
theorem new_refines :
    ReservedIds.new ⦃ ids => HasWords ids ∧ ∀ id : I16, reservedOf ids id.val ↔ Spec.none id.val ⦄ := by
  unfold ReservedIds.new
  apply WP.spec_bind (alloc.vec.from_elem_global_spec core.clone.CloneU32 0#u32 WORDS rfl)
  rintro words ⟨hVal, hLength⟩
  have hWordCount : WORDS.val = 2048 := by simp [WORDS]
  have hHas : HasWords { words } := by
    unfold HasWords
    rw [hLength, hWordCount]
  simp only [WP.spec_ok]
  refine ⟨hHas, fun id => ?_⟩
  rw [reservedOf_iff (word_lt hHas id)]
  simp [hVal, Spec.none]

/-- `activeRequestIds.contains(id)` (`:289`). -/
theorem contains_refines (ids : ReservedIds) (hWords : HasWords ids) (id : I16) :
    ReservedIds.contains ids id ⦃ found => found = true ↔ reservedOf ids id.val ⦄ := by
  unfold ReservedIds.contains
  apply WP.spec_bind (word_of_spec id)
  intro word hWord
  rw [alloc.vec.Vec.index_slice_index]
  have hLt : word.val < ids.words.length := hWord ▸ word_lt hWords id
  apply WP.spec_bind (alloc.vec.Vec.index_usize_spec ids.words word hLt)
  intro value hValue
  apply WP.spec_bind (bit_of_spec id)
  intro bit hBit
  simp only [lift, bind_ok, WP.spec_ok]
  rw [reservedOf_iff (word_lt hWords id)]
  have hAnd : (value &&& bit).val = (value.val.testBit (place id.val % 32)).toNat * 2 ^ (place id.val % 32) := by
    rw [UScalar.val_and, hBit, Nat.and_two_pow]
  have hSame : ids.words.val[place id.val / 32]'(word_lt hWords id) = value := by
    rw [hValue]
    simp only [hWord]
  rw [hSame, ← BitVec.testBit_toNat]
  change _ ↔ value.val.testBit _ = true
  have hZero : (value &&& bit != 0#u32) = true ↔ (value &&& bit).val ≠ 0 := by
    simp only [bne_iff_ne, ne_eq]
    exact not_congr ⟨fun h => by rw [h]; rfl, fun h => UScalar.eq_of_val_eq h⟩
  rw [hZero, hAnd]
  cases value.val.testBit (place id.val % 32) <;> simp

/-- What replacing the word of `id` does to every id. -/
theorem reservedOf_set {ids : ReservedIds} (hWords : HasWords ids) (id : I16) {word : Usize}
    (hWord : word.val = place id.val / 32) (value : U32) :
    HasWords { words := ids.words.set word value } ∧
      ∀ other : I16, reservedOf { words := ids.words.set word value } other.val ↔
        if place other.val / 32 = place id.val / 32 then value.bv.getLsbD (place other.val % 32) = true
        else reservedOf ids other.val := by
  have hHas : HasWords { words := ids.words.set word value } := by
    unfold HasWords
    rw [alloc.vec.Vec.set_length]
    exact hWords
  refine ⟨hHas, fun other => ?_⟩
  rw [reservedOf_iff (word_lt hHas other)]
  have hVal : (ids.words.set word value).val = ids.words.val.set word.val value := by simp
  simp only [hVal, List.getElem_set, hWord]
  by_cases hEq : place other.val / 32 = place id.val / 32
  · simp [hEq]
  · have hNe : ¬place id.val / 32 = place other.val / 32 := fun h => hEq h.symm
    simp only [hEq, hNe, ↓reduceIte]
    rw [reservedOf_iff (word_lt hWords other)]

/-- Two ids share their word and their bit only when they are the same id. -/
theorem same_place_iff (x y : I16) :
    place x.val / 32 = place y.val / 32 ∧ place y.val % 32 = place x.val % 32 ↔ x.val = y.val := by
  constructor
  · rintro ⟨hDiv, hMod⟩
    apply place_injective
    rw [← Nat.div_add_mod (place x.val) 32, ← Nat.div_add_mod (place y.val) 32, hDiv, hMod]
  · intro h
    simp [h]

/-- `withNewId`: an id is taken exactly when it was free, and then it alone is reserved in addition
(`:274`, `:289-290`). -/
theorem reserve_refines (ids : ReservedIds) (hWords : HasWords ids) (id : I16) :
    ReservedIds.reserve ids id
      ⦃ isTaken next => HasWords next ∧ (isTaken = true ↔ ¬reservedOf ids id.val) ∧
        ∀ other : I16, reservedOf next other.val ↔ withId (reservedOf ids) id.val other.val ⦄ := by
  unfold ReservedIds.reserve
  apply WP.spec_bind (contains_refines ids hWords id)
  intro found hFound
  cases found
  · have hFree : ¬reservedOf ids id.val := fun h => Bool.false_ne_true (hFound.mpr h)
    simp only [Bool.false_eq_true, ↓reduceIte]
    apply WP.spec_bind (word_of_spec id)
    intro word hWord
    apply WP.spec_bind (bit_of_spec id)
    intro bit hBit
    rw [alloc.vec.Vec.index_mut_slice_index]
    have hLt : word.val < ids.words.length := hWord ▸ word_lt hWords id
    apply WP.spec_bind (alloc.vec.Vec.index_mut_usize_spec ids.words word hLt)
    rintro ⟨value, back⟩ ⟨hValue, hBack⟩
    simp only [uncurry_apply_pair, lift, bind_ok, WP.spec_ok, WP.uncurry'_pair, hBack]
    obtain ⟨hHas, hSet⟩ := reservedOf_set hWords id hWord (value ||| bit)
    refine ⟨hHas, by simpa using hFree, fun other => ?_⟩
    rw [hSet other]
    unfold withId
    rw [← same_place_iff]
    by_cases hEq : place other.val / 32 = place id.val / 32
    · rw [reservedOf_iff (word_lt hWords other)]
      simp only [hEq, ↓reduceIte, true_and, UScalar.bv_or, BitVec.getLsbD_or, Bool.or_eq_true,
        getLsbD_bit hBit, decide_eq_true_eq, hValue, hWord]
    · simp [hEq]
  · have hTaken : reservedOf ids id.val := hFound.mp rfl
    simp only [↓reduceIte, WP.spec_ok]
    refine ⟨hWords, by simpa using hTaken, fun other => ?_⟩
    unfold withId
    constructor
    · exact Or.inl
    · rintro (h | h)
      · exact h
      · rw [h]
        exact hTaken

/-- `withDropped`: exactly the id that is given back is free again (`:241`, `:259`). -/
theorem release_refines (ids : ReservedIds) (hWords : HasWords ids) (id : I16) :
    ReservedIds.release ids id
      ⦃ next => HasWords next ∧
        ∀ other : I16, reservedOf next other.val ↔ withoutId (reservedOf ids) id.val other.val ⦄ := by
  unfold ReservedIds.release
  apply WP.spec_bind (word_of_spec id)
  intro word hWord
  apply WP.spec_bind (bit_of_spec id)
  intro bit hBit
  simp only [lift, bind_ok]
  rw [alloc.vec.Vec.index_mut_slice_index]
  have hLt : word.val < ids.words.length := hWord ▸ word_lt hWords id
  apply WP.spec_bind (alloc.vec.Vec.index_mut_usize_spec ids.words word hLt)
  rintro ⟨value, back⟩ ⟨hValue, hBack⟩
  simp only [uncurry_apply_pair, WP.spec_ok, hBack]
  obtain ⟨hHas, hSet⟩ := reservedOf_set hWords id hWord (value &&& ~~~bit)
  refine ⟨hHas, fun other => ?_⟩
  rw [hSet other]
  unfold withoutId
  rw [ne_eq, ← same_place_iff]
  by_cases hEq : place other.val / 32 = place id.val / 32
  · rw [reservedOf_iff (word_lt hWords other)]
    have hBits : place other.val % 32 < 32 := Nat.mod_lt _ (by decide)
    simp only [hEq, ↓reduceIte, true_and, UScalar.bv_and, UScalar.bv_not, BitVec.getLsbD_and,
      BitVec.getLsbD_not, Bool.and_eq_true, Bool.not_eq_true', getLsbD_bit hBit, decide_eq_false_iff_not,
      hValue, hWord]
    simp [hBits]
  · simp [hEq]

/-- Reserving an id twice. -/
def reserveTwice (ids : ReservedIds) (id : I16) : Result (Bool × ReservedIds) := do
  let (_, once) ← ReservedIds.reserve ids id
  ReservedIds.reserve once id

/-- `waitingIdsDiffer`: a reserved id is given to no second question, whatever other ids there are
(`:289`). -/
theorem reserved_id_is_unique (ids : ReservedIds) (hWords : HasWords ids) (id : I16) :
    reserveTwice ids id ⦃ isTaken _ => isTaken = false ⦄ := by
  unfold reserveTwice
  apply WP.spec_bind (reserve_refines ids hWords id)
  rintro ⟨_, once⟩ ⟨hOnce, -, hReserved⟩
  apply WP.spec_mono (reserve_refines once hOnce id)
  rintro ⟨isTaken, _⟩ ⟨-, hTaken, -⟩
  have hHeld : reservedOf once id.val := (hReserved id).mpr (Or.inr rfl)
  cases isTaken
  · simp
  · exact absurd hHeld (hTaken.mp rfl)

/-- The outcome of the contract that an outcome stands for. -/
def outcomeOf : QuestionOutcome → Outcome
  | .Answered => .answered
  | .DuplicateId => .duplicateId
  | .Failed => .failed
  | .Unexpected => .unexpected

/-- The reserved ids after a question with `id` came out as `outcome`, before any other id is drawn. -/
def settle (ids : ReservedIds) (id : I16) (outcome : QuestionOutcome) : Result ReservedIds := do
  let step ← QuestionStep.after outcome
  match step with
  | .ReleaseAndAnswer => ReservedIds.release ids id
  | .AskAgain => ok ids
  | .FailAndDrop => ok ids

/-- `withAnswer`, `withDuplicate`, `withFailure`: only the answer to a question frees an id, and that id
is the one of the question (`:240-256`). -/
theorem release_requires_matching_completion (ids : ReservedIds) (hWords : HasWords ids) (id : I16)
    (outcome : QuestionOutcome) :
    settle ids id outcome
      ⦃ next => HasWords next ∧
        ∀ other : I16, reservedOf next other.val ↔
          afterOutcome (reservedOf ids) id.val (outcomeOf outcome) other.val ⦄ := by
  unfold settle
  cases outcome
  · simpa [QuestionStep.after, afterOutcome, outcomeOf] using release_refines ids hWords id
  all_goals simp [QuestionStep.after, afterOutcome, outcomeOf, WP.spec_ok, hWords]

/-- A failed question asks its client to drop it, a duplicate id asks again (`:245`, `:249`, `:256`). -/
theorem step_refines (outcome : QuestionOutcome) :
    QuestionStep.after outcome
      ⦃ step => (step = .AskAgain ↔ outcomeOf outcome = .duplicateId) ∧
        (step = .FailAndDrop ↔ outcomeOf outcome = .failed ∨ outcomeOf outcome = .unexpected) ⦄ := by
  cases outcome <;> simp [QuestionStep.after, outcomeOf, WP.spec_ok]

/-- The draws that are left after some of them, or nothing once a draw was refused. -/
def leftAfter : Nat → Result (Option IdDraws)
  | 0 => do
    let draws ← IdDraws.for_one_question
    ok (some draws)
  | taken + 1 => do
    let left ← leftAfter taken
    match left with
    | some draws => IdDraws.take draws
    | Option.none => ok Option.none

/-- `drawsAreBounded`: a question draws as often as Pekko allows and not once more (`:225`, `:282-284`). -/
theorem draws_bounded (taken : Nat) :
    leftAfter taken
      ⦃ left => left.map (fun draws => draws.left.val) =
        if taken ≤ maxDraws then some (maxDraws - taken) else Option.none ⦄ := by
  induction taken with
  | zero =>
    unfold leftAfter IdDraws.for_one_question
    have hShift : (1#u32 <<< 16#i32 : Result U32) ⦃ left => left.val = 65536 ⦄ := by
      apply WP.spec_mono (U32.ShiftLeft_IScalar_spec 1#u32 16#i32 (by decide) (by decide))
      rintro left ⟨hLeft, -⟩
      rw [hLeft]
      simp [U32.size, U32.numBits]
    simp only [Std.bind_assoc]
    apply WP.spec_bind hShift
    intro left hLeft
    simp [WP.spec_ok, hLeft, maxDraws]
  | succ taken ih =>
    unfold leftAfter
    apply WP.spec_bind ih
    intro left hLeft
    cases left with
    | none =>
      have hOver : ¬taken ≤ maxDraws := by
        intro h
        simp [h] at hLeft
      have hNext : ¬taken + 1 ≤ maxDraws := fun h => hOver (Nat.le_of_succ_le h)
      simp [WP.spec_ok, hNext]
    | some draws =>
      have hIn : taken ≤ maxDraws := by
        by_contra h
        simp [h] at hLeft
      have hVal : draws.left.val = maxDraws - taken := by simpa [hIn] using hLeft
      simp only [IdDraws.take]
      unfold maxDraws at *
      split
      · rename_i hZero
        have hNext : ¬taken + 1 ≤ 65536 := by scalar_tac
        simp only [WP.spec_ok, hNext, ↓reduceIte, Option.map_none]
      · rename_i hSome
        have hNext : taken + 1 ≤ 65536 := by scalar_tac
        apply WP.spec_bind (U32.sub_spec (by scalar_tac))
        intro rest hRest
        simp only [WP.spec_ok, hNext, ↓reduceIte, Option.map_some, Option.some.injEq]
        scalar_tac

end DnsRequestIds.Proofs
