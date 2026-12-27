/-
Proofs about the timer numbers of `groupBy` (#3163).

Apache Pekko v2.0.0 books, cancels and fires the subscription timer of a substream under the key of
the substream itself (`scheduleOnce(key, timeout)`, `StreamOfStreams.scala:449`, `:502`;
`cancelTimer(key)`, `:545`; `onTimer`, `:511-520`), so two keys never share a timer. fraktor books it
under a number instead. The theorems say that a number stands for one key in every state that any
sequence of bookings, replacements, cancellations and timeouts reaches, for every type of keys.
-/
import StreamDomain.Types
import StreamDomain.Funs

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev TimerNumbers := substream.timer_numbers.TimerNumbers

/-- An operation that meets a specification returns a value that meets it. -/
theorem ok_of_spec {α : Type} {m : Result α} {p : α → Prop} (h : WP.spec m p) :
    ∃ v, m = ok v ∧ p v := by
  cases m <;> simp_all

/-- The numbers that were given back: the part of the buffer that is in use. -/
def freeNumbers (s : TimerNumbers) : List U32 := s.free.val.take s.free_len.val

/-- The timers of `groupBy`: the numbers, and the number that each key has booked. -/
structure GroupByTimers (K : Type) where
  numbers : TimerNumbers
  booked : K → Option U32

/-- `scheduleOnce(key, timeout)`: a first booking, or the replacement of a timer. -/
def bookKey {K : Type} [DecidableEq K] (t : GroupByTimers K) (k : K) : Result (GroupByTimers K) := do
  let (number, numbers) ← substream.timer_numbers.TimerNumbers.book t.numbers (t.booked k)
  match number with
  | some n => ok { numbers, booked := Function.update t.booked k (some n) }
  | none => ok { t with numbers }

/-- `cancelTimer(key)`, also for a key without a timer. -/
def unbookKey {K : Type} [DecidableEq K] (t : GroupByTimers K) (k : K) : Result (GroupByTimers K) :=
  match t.booked k with
  | none => ok t
  | some n => do
    let numbers ← substream.timer_numbers.TimerNumbers.release t.numbers n
    ok { numbers, booked := Function.update t.booked k none }

/-- The states that some sequence of operations reaches from the start of the stage. -/
inductive Reachable {K : Type} [DecidableEq K] : GroupByTimers K → Prop
  | start (s : TimerNumbers) (h : substream.timer_numbers.TimerNumbers.new = ok s) :
      Reachable { numbers := s, booked := fun _ => none }
  | book (t u : GroupByTimers K) (k : K) (h : Reachable t) (e : bookKey t k = ok u) : Reachable u
  | cancel (t u : GroupByTimers K) (k : K) (h : Reachable t) (e : unbookKey t k = ok u) : Reachable u
  | timeout (t u : GroupByTimers K) (k : K) (n : U32) (h : Reachable t) (b : t.booked k = some n)
      (e : unbookKey t k = ok u) : Reachable u

/-- The booked and the free numbers are disjoint, and together they are the numbers below `issued`. -/
structure TimerNumbersInv {K : Type} (t : GroupByTimers K) : Prop where
  in_buffer : t.numbers.free_len.val ≤ t.numbers.free.val.length
  free_nodup : (freeNumbers t.numbers).Nodup
  disjoint : ∀ k n, t.booked k = some n → n ∉ freeNumbers t.numbers
  one_key : ∀ a b n, t.booked a = some n → t.booked b = some n → a = b
  gap_free : ∀ n : U32,
    n.val < t.numbers.issued.val ↔ n ∈ freeNumbers t.numbers ∨ ∃ k, t.booked k = some n

/- Informal: a booking without a number takes the last free one; with none free it takes the next new
one; it takes none only when no number is left. -/
theorem timer_numbers_book_takes_free_then_new (s : TimerNumbers)
    (h : s.free_len.val ≤ s.free.val.length) :
    ∃ r u, substream.timer_numbers.TimerNumbers.book s none = ok (r, u) ∧
      u.free_len.val ≤ u.free.val.length ∧
      ((∃ n, r = some n ∧ freeNumbers s = freeNumbers u ++ [n] ∧ u.issued = s.issued) ∨
       (r = some s.issued ∧ freeNumbers s = [] ∧ freeNumbers u = [] ∧
          u.issued.val = s.issued.val + 1) ∨
       (r = none ∧ u = s ∧ freeNumbers s = [] ∧ s.issued.val = U32.max)) := by
  unfold substream.timer_numbers.TimerNumbers.book
  by_cases hf : s.free_len > 0#usize
  · obtain ⟨i, hi, hv⟩ := ok_of_spec (Usize.sub_spec (x := s.free_len) (y := 1#usize) (by scalar_tac))
    have hlt : i.val < s.free.val.length := by scalar_tac
    refine ⟨some (s.free.val[i.val]), { s with free_len := i }, ?_, by simp; scalar_tac, Or.inl ⟨_, rfl, ?_, rfl⟩⟩
    · simp [core.option.Option.is_some, hf, hi, alloc.vec.Vec.index_usize, hlt]
    · have : s.free_len.val = i.val + 1 := by scalar_tac
      simp only [freeNumbers, this, List.take_add_one, List.getElem?_eq_getElem hlt, Option.toList_some]
  · have h0 : s.free_len.val = 0 := by scalar_tac
    have hmax : core.num.U32.MAX.val = U32.max := by 
      simp [core.num.U32.MAX, U32.max, U32.rMax]
      norm_num [U32.numBits]
    by_cases hm : s.issued = core.num.U32.MAX
    · refine ⟨none, s, by simp [core.option.Option.is_some, hf, hm], h, Or.inr (Or.inr ?_)⟩
      exact ⟨rfl, rfl, by simp [freeNumbers, h0], by rw [hm, hmax]⟩
    · obtain ⟨i, hi, hv⟩ := ok_of_spec (U32.add_spec (x := s.issued) (y := 1#u32) (by
        have hne : s.issued.val ≠ U32.max := fun hv => hm (UScalar.eq_of_val_eq (hv.trans hmax.symm))
        scalar_tac))
      refine ⟨some s.issued, { s with issued := i }, ?_, h, Or.inr (Or.inl ?_)⟩
      · simp [core.option.Option.is_some, hf, hm, hi]
      · exact ⟨rfl, by simp [freeNumbers, h0], by simp [freeNumbers, h0], by scalar_tac⟩

/- Informal: a number that is given back becomes the last free one, and nothing else changes. -/
theorem timer_numbers_release_adds_one_free (s : TimerNumbers) (n : U32)
    (h : s.free_len.val ≤ s.free.val.length) (hm : s.free_len.val < Usize.max) :
    ∃ u, substream.timer_numbers.TimerNumbers.release s n = ok u ∧
      u.free_len.val ≤ u.free.val.length ∧ freeNumbers u = freeNumbers s ++ [n] ∧
      u.issued = s.issued := by
  unfold substream.timer_numbers.TimerNumbers.release
  obtain ⟨i, hi, hv⟩ := ok_of_spec (Usize.add_spec (x := s.free_len) (y := 1#usize) (by scalar_tac))
  have hv' : i.val = s.free_len.val + 1 := by scalar_tac
  by_cases hl : s.free_len < alloc.vec.Vec.len s.free
  · have hlt : s.free_len.val < s.free.val.length := by scalar_tac
    refine ⟨{ s with free := s.free.set s.free_len n, free_len := i }, ?_, ?_, ?_, rfl⟩
    · simp [hl, hi, alloc.vec.Vec.index_mut_usize, alloc.vec.Vec.index_usize, hlt]
    · simp; scalar_tac
    · simp only [freeNumbers, hv', List.take_add_one, alloc.vec.Vec.set_val_eq]
      rw [List.take_set_of_le (Nat.le_refl _), List.getElem?_set_self hlt]
      rfl
  · have he : s.free_len.val = s.free.val.length := by scalar_tac
    obtain ⟨v, hp, hvv⟩ := ok_of_spec (alloc.vec.Vec.push_spec s.free n (by scalar_tac))
    refine ⟨{ s with free := v, free_len := i }, ?_, ?_, ?_, rfl⟩
    · simp [hl, hi, hp]
    · simp [hvv]; scalar_tac
    · simp [freeNumbers, hv', hvv, he]

/- Informal: a key that still has a timer keeps its number, and the numbers do not change. -/
theorem timer_numbers_replacement_keeps_the_number (s : TimerNumbers) (n : U32) :
    substream.timer_numbers.TimerNumbers.book s (some n) = ok (some n, s) := by
  simp [substream.timer_numbers.TimerNumbers.book, core.option.Option.is_some]

/-- While a number is booked, fewer numbers are free than were made. -/
theorem free_lt_issued {K : Type} {t : GroupByTimers K} (inv : TimerNumbersInv t) {k : K} {n : U32}
    (b : t.booked k = some n) : t.numbers.free_len.val < t.numbers.issued.val := by
  have hn : (n :: freeNumbers t.numbers).Nodup := List.nodup_cons.mpr ⟨inv.disjoint k n b, inv.free_nodup⟩
  have hinj : Function.Injective (fun x : U32 => x.val) := fun a b h => by
    simp only at h
    scalar_tac
  have hsub : (n :: freeNumbers t.numbers).map (fun x : U32 => x.val) ⊆ List.range t.numbers.issued.val := by
    intro v hv
    obtain ⟨x, hx, rfl⟩ := List.mem_map.mp hv
    refine List.mem_range.mpr ((inv.gap_free x).mpr ?_)
    rcases List.mem_cons.mp hx with rfl | hx
    · exact Or.inr ⟨k, b⟩
    · exact Or.inl hx
  have hle := (List.subperm_of_subset (hn.map hinj) hsub).length_le
  have := inv.in_buffer
  simp [freeNumbers] at hle
  scalar_tac

/- Informal: a booking succeeds in every state with the invariant, and keeps it. -/
theorem timer_numbers_book_keeps_the_invariant {K : Type} [DecidableEq K] (t : GroupByTimers K) (k : K)
    (inv : TimerNumbersInv t) : ∃ u, bookKey t k = ok u ∧ TimerNumbersInv u := by
  rcases hb : t.booked k with _ | n
  · obtain ⟨r, s, he, hl, hc⟩ := timer_numbers_book_takes_free_then_new t.numbers inv.in_buffer
    have hnd := inv.free_nodup
    rcases hc with ⟨n, rfl, hf, hi⟩ | ⟨rfl, hf, hf', hi⟩ | ⟨rfl, rfl, -, -⟩
    · have hfree : n ∈ freeNumbers t.numbers := by simp [hf]
      have hno : ∀ a, t.booked a ≠ some n := fun a ha => inv.disjoint a n ha hfree
      rw [hf, List.nodup_append] at hnd
      refine ⟨_, by simp [bookKey, hb, he]; rfl, ⟨hl, hnd.1, ?_, ?_, ?_⟩⟩
      · intro a m ha hm
        by_cases hk : a = k
        · subst hk
          simp at ha
          subst ha
          exact hnd.2.2 _ hm _ (by simp) rfl
        · simp [Function.update_of_ne hk] at ha
          exact inv.disjoint a m ha (by simp [hf, hm])
      · intro a b m ha hb'
        by_cases hka : a = k <;> by_cases hkb : b = k <;> simp_all [Function.update_of_ne]
        exact inv.one_key a b m ha hb'
      · intro m
        simp only [hi, inv.gap_free m, hf, List.mem_append, List.mem_singleton]
        constructor
        · rintro ((hm | rfl) | ⟨a, ha⟩)
          · exact Or.inl hm
          · exact Or.inr ⟨k, by simp⟩
          · have hk : a ≠ k := by rintro rfl; simp [hb] at ha
            exact Or.inr ⟨a, by simp [Function.update_of_ne hk, ha]⟩
        · rintro (hm | ⟨a, ha⟩)
          · exact Or.inl (Or.inl hm)
          · by_cases hk : a = k
            · subst hk
              simp at ha
              exact Or.inl (Or.inr ha.symm)
            · simp [Function.update_of_ne hk] at ha
              exact Or.inr ⟨a, ha⟩
    · have hno : ∀ a, t.booked a ≠ some t.numbers.issued := fun a ha => by
        have := (inv.gap_free t.numbers.issued).mpr (Or.inr ⟨a, ha⟩)
        scalar_tac
      refine ⟨_, by simp [bookKey, hb, he]; rfl, ⟨hl, by simp [hf'], by simp [hf'], ?_, ?_⟩⟩
      · intro a b m ha hb'
        by_cases hka : a = k <;> by_cases hkb : b = k <;> simp_all [Function.update_of_ne]
        exact inv.one_key a b m ha hb'
      · intro m
        have hg := inv.gap_free m
        simp only [hf, List.not_mem_nil, false_or] at hg
        simp only [hf', List.not_mem_nil, false_or, hi]
        constructor
        · intro hm
          by_cases hlt : m.val < t.numbers.issued.val
          · obtain ⟨a, ha⟩ := hg.mp hlt
            have hk : a ≠ k := by rintro rfl; simp [hb] at ha
            exact ⟨a, by simp [Function.update_of_ne hk, ha]⟩
          · have : m = t.numbers.issued := by scalar_tac
            exact ⟨k, by simp [this]⟩
        · rintro ⟨a, ha⟩
          by_cases hk : a = k
          · subst hk
            simp at ha
            subst ha
            scalar_tac
          · simp [Function.update_of_ne hk] at ha
            have := hg.mpr ⟨a, ha⟩
            scalar_tac
    · exact ⟨t, by simp [bookKey, hb, he], inv⟩
  · refine ⟨t, ?_, inv⟩
    have : Function.update t.booked k (some n) = t.booked := by rw [← hb]; exact Function.update_eq_self k _
    simp [bookKey, hb, timer_numbers_replacement_keeps_the_number, this]

/- Informal: a cancellation or a timeout succeeds in every state with the invariant, and keeps it. -/
theorem timer_numbers_unbook_keeps_the_invariant {K : Type} [DecidableEq K] (t : GroupByTimers K) (k : K)
    (inv : TimerNumbersInv t) : ∃ u, unbookKey t k = ok u ∧ TimerNumbersInv u := by
  rcases hb : t.booked k with _ | n
  · exact ⟨t, by simp [unbookKey, hb], inv⟩
  · have hlt := free_lt_issued inv hb
    obtain ⟨s, he, hl, hf, hi⟩ :=
      timer_numbers_release_adds_one_free t.numbers n inv.in_buffer (by scalar_tac)
    have old : ∀ a m, Function.update t.booked k none a = some m → a ≠ k ∧ t.booked a = some m := by
      intro a m ha
      by_cases hk : a = k
      · subst hk; simp at ha
      · exact ⟨hk, by simpa [Function.update_of_ne hk] using ha⟩
    refine ⟨_, by simp [unbookKey, hb, he]; rfl, ⟨hl, ?_, ?_, ?_, ?_⟩⟩
    · rw [hf, List.nodup_append]
      refine ⟨inv.free_nodup, by simp, ?_⟩
      intro a ha b hb' hab
      simp at hb'
      subst hab hb'
      exact inv.disjoint k _ hb ha
    · intro a m ha hm
      obtain ⟨hk, ha⟩ := old a m ha
      simp only [hf, List.mem_append, List.mem_singleton] at hm
      rcases hm with hm | rfl
      · exact inv.disjoint a m ha hm
      · exact hk (inv.one_key a k _ ha hb)
    · intro a b m ha hb'
      exact inv.one_key a b m (old a m ha).2 (old b m hb').2
    · intro m
      simp only [hi, inv.gap_free m, hf, List.mem_append, List.mem_singleton]
      constructor
      · rintro (hm | ⟨a, ha⟩)
        · exact Or.inl (Or.inl hm)
        · by_cases hk : a = k
          · subst hk
            simp [hb] at ha
            exact Or.inl (Or.inr ha.symm)
          · exact Or.inr ⟨a, by simp [Function.update_of_ne hk, ha]⟩
      · rintro ((hm | rfl) | ⟨a, ha⟩)
        · exact Or.inl hm
        · exact Or.inr ⟨k, hb⟩
        · exact Or.inr ⟨a, (old a m ha).2⟩

/- Informal: in every reachable state the booked and the free numbers are disjoint, and together they
are the numbers below `issued` without a gap. -/
theorem timer_numbers_reachable_invariant {K : Type} [DecidableEq K] (t : GroupByTimers K)
    (h : Reachable t) : TimerNumbersInv t := by
  induction h with
  | start s e =>
    simp [substream.timer_numbers.TimerNumbers.new] at e
    subst e
    constructor <;> simp [freeNumbers]
  | book t u k _ e ih =>
    obtain ⟨v, hv, inv⟩ := timer_numbers_book_keeps_the_invariant t k ih
    rw [hv] at e
    rw [Result.ok.injEq] at e
    exact e ▸ inv
  | cancel t u k _ e ih | timeout t u k n _ b e ih =>
    obtain ⟨v, hv, inv⟩ := timer_numbers_unbook_keeps_the_invariant t k ih
    rw [hv] at e
    rw [Result.ok.injEq] at e
    exact e ▸ inv

/- Informal: no operation on a reachable state panics or overflows, whatever the key is. -/
theorem timer_numbers_operations_never_fail {K : Type} [DecidableEq K] (t : GroupByTimers K)
    (h : Reachable t) (k : K) : (∃ u, bookKey t k = ok u) ∧ (∃ u, unbookKey t k = ok u) := by
  have inv := timer_numbers_reachable_invariant t h
  obtain ⟨u, hu, -⟩ := timer_numbers_book_keeps_the_invariant t k inv
  obtain ⟨v, hv, -⟩ := timer_numbers_unbook_keeps_the_invariant t k inv
  exact ⟨⟨u, hu⟩, ⟨v, hv⟩⟩

/- Informal: two keys never have the same number, as in Pekko, where the key itself names the timer
(`StreamOfStreams.scala:449`, `:502`). So a timeout finds the one key that it belongs to. -/
theorem timer_numbers_two_keys_never_share {K : Type} [DecidableEq K] (t : GroupByTimers K)
    (h : Reachable t) (a b : K) (n : U32) (ha : t.booked a = some n) (hb : t.booked b = some n) :
    a = b :=
  (timer_numbers_reachable_invariant t h).one_key a b n ha hb

/- Informal: the number that a key without a timer gets is one that no key had. -/
theorem timer_numbers_new_booking_is_unoccupied {K : Type} [DecidableEq K] (t u : GroupByTimers K)
    (h : Reachable t) (k : K) (hk : t.booked k = none) (e : bookKey t k = ok u) (n : U32)
    (hn : u.booked k = some n) : ∀ a, t.booked a ≠ some n := by
  intro a ha
  have hne : a ≠ k := by rintro rfl; simp [hk] at ha
  have hu : u.booked a = some n := by
    obtain ⟨r, s, he, -, -⟩ :=
      timer_numbers_book_takes_free_then_new t.numbers (timer_numbers_reachable_invariant t h).in_buffer
    rcases r with _ | m <;> simp [bookKey, hk, he] at e <;> subst e <;>
      simp [Function.update_of_ne hne, ha]
  exact hne (timer_numbers_two_keys_never_share u (.book t u k h e) a k n hu hn)

/- Informal: a key without a timer stays without one only when every number below `u32::MAX` is
booked: a free number is never overlooked. -/
theorem timer_numbers_refused_iff_all_booked {K : Type} [DecidableEq K] (t u : GroupByTimers K)
    (h : Reachable t) (k : K) (hk : t.booked k = none) (e : bookKey t k = ok u) :
    u.booked k = none ↔ ∀ n : U32, n.val < U32.max → ∃ a, t.booked a = some n := by
  have inv := timer_numbers_reachable_invariant t h
  obtain ⟨r, s, he, -, hc⟩ := timer_numbers_book_takes_free_then_new t.numbers inv.in_buffer
  rcases hc with ⟨n, rfl, hf, -⟩ | ⟨rfl, hf, -, hi⟩ | ⟨rfl, rfl, hf, hm⟩ <;>
    simp [bookKey, hk, he] at e <;> subst e
  · simp only [Function.update_self, reduceCtorEq, false_iff]
    intro all
    have hfree : n ∈ freeNumbers t.numbers := by simp [hf]
    have := (inv.gap_free n).mpr (Or.inl hfree)
    obtain ⟨a, ha⟩ := all n (by scalar_tac)
    exact inv.disjoint a n ha hfree
  · simp only [Function.update_self, reduceCtorEq, false_iff]
    intro all
    obtain ⟨a, ha⟩ := all t.numbers.issued (by scalar_tac)
    have := (inv.gap_free t.numbers.issued).mpr (Or.inr ⟨a, ha⟩)
    scalar_tac
  · simp only [hk, true_iff]
    intro n hn
    simpa [hf] using (inv.gap_free n).mp (by scalar_tac)

/- Informal: after a cancellation or a timeout no key has the number, and every other key keeps its
own (`cancelTimer(key)`, `StreamOfStreams.scala:545`; `onTimer`, `:511-520`). -/
theorem timer_numbers_unbook_frees_only_its_key {K : Type} [DecidableEq K] (t u : GroupByTimers K)
    (h : Reachable t) (k : K) (n : U32) (hk : t.booked k = some n) (e : unbookKey t k = ok u) :
    (∀ a, u.booked a ≠ some n) ∧ ∀ a, a ≠ k → u.booked a = t.booked a := by
  have inv := timer_numbers_reachable_invariant t h
  obtain ⟨s, he, -, -, -⟩ :=
    timer_numbers_release_adds_one_free t.numbers n inv.in_buffer
      (by have := free_lt_issued inv hk; scalar_tac)
  simp [unbookKey, hk, he] at e
  subst e
  refine ⟨fun a ha => ?_, fun a ha => by simp [Function.update_of_ne ha]⟩
  by_cases hak : a = k
  · subst hak; simp at ha
  · simp [Function.update_of_ne hak] at ha
    exact hak (inv.one_key a k n ha hk)

end StreamDomain.Proofs
