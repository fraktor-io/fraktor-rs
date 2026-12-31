-- SPDX-License-Identifier: Apache-2.0
import ItfCache.Funs

/-!
Which entry IDs of `itf-cache/manifests/*.json` name a mutant entry (#2957).

`IsMutantEntry` states the documented rule on the `/`-separated segments of the ID. The extracted
`is_mutant_entry_bytes` never splits the ID; it scans the offsets once. The proof goes in three steps:
1. a comparison at an offset is a prefix test on the rest of the bytes (`matches_at_spec`);
2. the loop is the list function `scan` (`loop_scans`);
3. `scan` finds a mark exactly when a segment of `List.splitOn` carries one (`scan_segments`).

The step from `&str` to its UTF-8 bytes is not extracted. The tests of the crate cover it.
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain.MutantEntry

/-! ### The rule -/

/-- The character codes of a text, which are its UTF-8 bytes for the ASCII texts used here. -/
def bytes (text : String) : List Nat := text.toList.map Char.toNat

/-- A segment marks a mutant entry by its whole name or by the infix of the replay harnesses. -/
def MarksMutant (segment : List Nat) : Prop :=
  segment = bytes "mutant" ∨ segment = bytes "invariant_mutant" ∨
    bytes "_rejects_each_mutant_" <:+: segment

/-- An entry ID names a mutant entry when one of its `/`-separated segments marks one. -/
def IsMutantEntry (entry : List Nat) : Prop :=
  ∃ segment ∈ entry.splitOn 47, MarksMutant segment

instance (segment : List Nat) : Decidable (MarksMutant segment) := by
  unfold MarksMutant; infer_instance

instance (entry : List Nat) : Decidable (IsMutantEntry entry) := by
  unfold IsMutantEntry; infer_instance

/-! ### The scan over the offsets -/

/-- `rest` starts with the whole segment `word`. -/
def segmentAt (word rest : List Nat) : Prop :=
  word <+: rest ∧ (rest.drop word.length = [] ∨ (rest.drop word.length).head? = some 47)

/-- What the loop decides at one offset. -/
def markAt (start : Bool) (rest : List Nat) : Prop :=
  bytes "_rejects_each_mutant_" <+: rest ∨
    (start = true ∧ (segmentAt (bytes "mutant") rest ∨ segmentAt (bytes "invariant_mutant") rest))

/-- The loop on a list: `start` tells whether a segment starts here. -/
def scan (start : Bool) : List Nat → Prop
  | [] => False
  | c :: rest => markAt start (c :: rest) ∨ scan (decide (c = 47)) rest

theorem splitOn_slash (rest : List Nat) : (47 :: rest).splitOn 47 = [] :: rest.splitOn 47 := by
  simp [List.splitOn, List.splitOnP_cons_eq_ite_modifyHead]

theorem splitOn_other (c : Nat) (rest head : List Nat) (tail : List (List Nat)) (hc : c ≠ 47)
    (h : rest.splitOn 47 = head :: tail) : (c :: rest).splitOn 47 = (c :: head) :: tail := by
  simp only [List.splitOn] at h ⊢
  simp [List.splitOnP_cons_eq_ite_modifyHead, hc, h]

theorem splitOn_cons (l : List Nat) : ∃ head tail, l.splitOn 47 = head :: tail :=
  List.exists_cons_of_ne_nil (List.splitOnP_ne_nil _ l)

/-- A word without `/` starts the text exactly when it starts the first segment. -/
theorem prefix_first (l : List Nat) : ∀ (head : List Nat) (tail : List (List Nat)) (word : List Nat),
    l.splitOn 47 = head :: tail → 47 ∉ word → (word <+: l ↔ word <+: head) := by
  induction l with
  | nil =>
    intro head tail word h _
    simp only [List.splitOn_nil, List.cons.injEq] at h
    rw [← h.1]
  | cons c rest ih =>
    intro head tail word h hword
    cases word with
    | nil => simp
    | cons d word =>
      simp only [List.mem_cons, not_or] at hword
      by_cases hc : c = 47
      · subst hc
        rw [splitOn_slash, List.cons.injEq] at h
        rw [← h.1]
        simp [List.cons_prefix_cons, Ne.symm hword.1]
      · obtain ⟨first, others, hrest⟩ := splitOn_cons rest
        rw [splitOn_other c rest first others hc hrest, List.cons.injEq] at h
        rw [← h.1, List.cons_prefix_cons, List.cons_prefix_cons, ih first others word hrest hword.2]

/-- A word without `/` is the segment at the start of the text exactly when it is the first one. -/
theorem segment_first (l : List Nat) : ∀ (head : List Nat) (tail : List (List Nat)) (word : List Nat),
    l.splitOn 47 = head :: tail → 47 ∉ word → (segmentAt word l ↔ head = word) := by
  induction l with
  | nil =>
    intro head tail word h _
    simp only [List.splitOn_nil, List.cons.injEq] at h
    rw [← h.1]
    simp [segmentAt, eq_comm]
  | cons c rest ih =>
    intro head tail word h hword
    by_cases hc : c = 47
    · subst hc
      rw [splitOn_slash, List.cons.injEq] at h
      rw [← h.1]
      cases word with
      | nil => simp [segmentAt]
      | cons d word =>
        simp only [List.mem_cons, not_or] at hword
        simp [segmentAt, List.cons_prefix_cons, Ne.symm hword.1]
    · obtain ⟨first, others, hrest⟩ := splitOn_cons rest
      rw [splitOn_other c rest first others hc hrest, List.cons.injEq] at h
      rw [← h.1]
      cases word with
      | nil => simp [segmentAt, hc]
      | cons d word =>
        simp only [List.mem_cons, not_or] at hword
        have := ih first others word hrest hword.2
        simp only [segmentAt] at this
        simp only [segmentAt, List.cons_prefix_cons, List.length_cons, List.drop_succ_cons,
          List.cons.injEq, and_assoc, this]
        exact and_congr_left' eq_comm

theorem regroup (starts mutant invariant within others : Prop) :
    (starts ∨ mutant ∨ invariant) ∨ within ∨ others ↔
      (mutant ∨ invariant ∨ starts ∨ within) ∨ others := by
  tauto

/-- From the start of a segment the scan finds a mark exactly when some segment carries one. From
within a segment only the infix can still occur in the rest of that segment. -/
theorem scan_segments (l : List Nat) : ∀ (head : List Nat) (tail : List (List Nat)),
    l.splitOn 47 = head :: tail →
      (scan true l ↔ MarksMutant head ∨ ∃ s ∈ tail, MarksMutant s) ∧
      (scan false l ↔ bytes "_rejects_each_mutant_" <:+: head ∨ ∃ s ∈ tail, MarksMutant s) := by
  have hinfix : 47 ∉ bytes "_rejects_each_mutant_" := by decide
  have hmutant : 47 ∉ bytes "mutant" := by decide
  have hinvariant : 47 ∉ bytes "invariant_mutant" := by decide
  have empty : ¬ MarksMutant [] := by decide
  have emptyInfix : ¬ bytes "_rejects_each_mutant_" <:+: [] := by decide
  induction l with
  | nil =>
    intro head tail h
    simp only [List.splitOn_nil, List.cons.injEq] at h
    rw [← h.1, ← h.2]
    simp [scan, empty, emptyInfix]
  | cons c rest ih =>
    intro head tail h
    have first := prefix_first _ head tail _ h hinfix
    have isMutant := segment_first _ head tail _ h hmutant
    have isInvariant := segment_first _ head tail _ h hinvariant
    obtain ⟨next, others, hrest⟩ := splitOn_cons rest
    obtain ⟨fromStart, within⟩ := ih next others hrest
    simp only [scan, markAt, first, isMutant, isInvariant]
    by_cases hc : c = 47
    · subst hc
      rw [splitOn_slash, List.cons.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      have h1 : ¬ bytes "_rejects_each_mutant_" <+: [] := by decide
      have h2 : ¬ [] = bytes "mutant" := by decide
      have h3 : ¬ [] = bytes "invariant_mutant" := by decide
      simp [h1, h2, h3, empty, emptyInfix, fromStart, hrest]
    · rw [splitOn_other c rest next others hc hrest, List.cons.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      have whole : MarksMutant (c :: next) ↔ c :: next = bytes "mutant" ∨
          c :: next = bytes "invariant_mutant" ∨ bytes "_rejects_each_mutant_" <+: c :: next ∨
          bytes "_rejects_each_mutant_" <:+: next := by
        rw [MarksMutant, List.infix_cons_iff]
      simp only [hc, decide_false, within, whole, List.infix_cons_iff, true_and,
        Bool.false_eq_true, false_and, or_false]
      exact ⟨regroup _ _ _ _ _, or_assoc.symm⟩

theorem scan_entry (l : List Nat) : scan true l ↔ IsMutantEntry l := by
  obtain ⟨head, tail, h⟩ := splitOn_cons l
  rw [(scan_segments l head tail h).1, IsMutantEntry, h]
  simp

/-! ### The extracted functions -/

/-- The bytes of a slice as naturals. -/
def values (text : Slice U8) : List Nat := text.val.map (·.val)

theorem values_length (text : Slice U8) : (values text).length = text.length := by
  simp [values]

theorem values_drop (text : Slice U8) (i : Nat) (h : i < text.val.length) :
    (values text).drop i = (text.val[i]).val :: (values text).drop (i + 1) := by
  rw [List.drop_eq_getElem_cons (by simpa [values] using h)]
  simp [values]

theorem matches_loop_spec (text : Slice U8) (offset : Usize) (word : Slice U8)
    (fits : offset.val + word.length ≤ text.length) :
    ∀ (n : Nat) (i : Usize), word.length - i.val = n → i.val ≤ word.length →
      matches_at_loop text offset word i ⦃ r =>
        r = true ↔ (values word).drop i.val <+: (values text).drop (offset.val + i.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn hi
    rw [matches_at_loop]
    have hend : ¬ i < Slice.len word := by scalar_tac
    have hdrop : (values word).drop i.val = [] := by
      apply List.drop_eq_nil_of_le
      rw [values_length]
      scalar_tac
    simp [hend, hdrop]
  | succ k ih =>
    intro i hn hi
    rw [matches_at_loop]
    have hlt : i < Slice.len word := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨at', hat⟩
    step as ⟨a, ha⟩
    step as ⟨b, hb⟩
    rw [values_drop word i.val (by scalar_tac), values_drop text (offset.val + i.val) (by scalar_tac),
      List.cons_prefix_cons]
    have hab : (word.val[i.val]'(by scalar_tac)).val = (text.val[offset.val + i.val]'(by scalar_tac)).val ↔
        a = b := by
      simp only [ha, hb, hat]
      constructor
      · intro h; exact UScalar.eq_of_val_eq h.symm
      · intro h; rw [h]
    rw [hab]
    by_cases same : a = b
    · simp only [same, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte, true_and]
      step as ⟨i', hi'⟩
      refine WP.spec_mono (ih i' (by scalar_tac) (by scalar_tac)) ?_
      intro r hr
      rw [hr, hi', Nat.add_assoc]
    · simp [same]

/-- The comparison at an offset is a prefix test on the rest of the bytes. -/
theorem matches_at_spec (text : Slice U8) (offset : Usize) (word : Slice U8)
    (inside : offset.val ≤ text.length) :
    matches_at text offset word ⦃ r =>
      r = true ↔ values word <+: (values text).drop offset.val ⦄ := by
  unfold matches_at
  have hle : ¬ offset > Slice.len text := by scalar_tac
  simp only [hle, ↓reduceIte]
  step as ⟨left, hleft⟩
  by_cases short : left < Slice.len word
  · simp only [short, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    intro h
    have := h.length_le
    rw [List.length_drop, values_length, values_length] at this
    scalar_tac
  · simp only [short, ↓reduceIte]
    refine WP.spec_mono (matches_loop_spec text offset word (by scalar_tac) _ 0#usize rfl (by simp)) ?_
    intro r hr
    simpa using hr

theorem is_segment_at_spec (text : Slice U8) (offset : Usize) (word : Slice U8)
    (inside : offset.val ≤ text.length) :
    is_segment_at text offset word ⦃ r =>
      r = true ↔ segmentAt (values word) ((values text).drop offset.val) ⦄ := by
  unfold is_segment_at
  step with matches_at_spec text offset word inside as ⟨found, hfound⟩
  cases found with
  | false =>
    have := hfound.not.mp (by simp)
    simp [segmentAt, this]
  | true =>
    have hprefix := hfound.mp rfl
    have fits := hprefix.length_le
    rw [List.length_drop, values_length, values_length] at fits
    simp only [↓reduceIte]
    step as ⟨last, hlast⟩
    simp only [segmentAt, hprefix, true_and, List.drop_drop, values_length]
    by_cases atEnd : last = Slice.len text
    · have : (values text).drop (offset.val + word.length) = [] := by
        apply List.drop_eq_nil_of_le
        rw [values_length]
        scalar_tac
      simp [atEnd, this]
    · simp only [atEnd, ↓reduceIte]
      step as ⟨next, hnext⟩
      rw [values_drop text (offset.val + word.length) (by scalar_tac)]
      simp only [SEPARATOR, hnext, hlast, reduceCtorEq, List.head?_cons, Option.some.injEq, false_or,
        decide_eq_true_eq]
      constructor
      · intro h; simp_all
      · intro h; exact UScalar.eq_of_val_eq (by simpa using h)

theorem values_infix : values REJECTS_EACH_MUTANT = bytes "_rejects_each_mutant_" := by
  simp only [REJECTS_EACH_MUTANT]; decide

theorem values_mutant : values MUTANT_SEGMENT = bytes "mutant" := by
  simp only [MUTANT_SEGMENT]; decide

theorem values_invariant : values INVARIANT_MUTANT_SEGMENT = bytes "invariant_mutant" := by
  simp only [INVARIANT_MUTANT_SEGMENT]; decide

theorem marks_mutant_at_spec (entry : Slice U8) (offset : Usize) (start : Bool)
    (inside : offset.val ≤ entry.length) :
    marks_mutant_at entry offset start ⦃ r =>
      r = true ↔ markAt start ((values entry).drop offset.val) ⦄ := by
  unfold marks_mutant_at markAt
  step with matches_at_spec entry offset REJECTS_EACH_MUTANT inside as ⟨found, hfound⟩
  rw [values_infix] at hfound
  rw [← hfound]
  cases found with
  | true => simp
  | false =>
    cases start with
    | false => simp
    | true =>
      simp only [Bool.false_eq_true, ↓reduceIte, false_or, true_and]
      step with is_segment_at_spec entry offset MUTANT_SEGMENT inside as ⟨whole, hwhole⟩
      rw [values_mutant] at hwhole
      rw [← hwhole]
      cases whole with
      | true => simp
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte, false_or]
        refine WP.spec_mono (is_segment_at_spec entry offset INVARIANT_MUTANT_SEGMENT inside) ?_
        intro r hr
        rw [hr, values_invariant]

theorem loop_scans (entry : Slice U8) :
    ∀ (n : Nat) (offset : Usize) (start : Bool), entry.length - offset.val = n →
      offset.val ≤ entry.length →
      is_mutant_entry_bytes_loop entry start offset ⦃ r =>
        r = true ↔ scan start ((values entry).drop offset.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro offset start hn inside
    rw [is_mutant_entry_bytes_loop]
    have hend : ¬ offset < Slice.len entry := by scalar_tac
    have hdrop : (values entry).drop offset.val = [] := by
      apply List.drop_eq_nil_of_le
      rw [values_length]
      scalar_tac
    simp [hend, hdrop, scan]
  | succ k ih =>
    intro offset start hn inside
    rw [is_mutant_entry_bytes_loop]
    have hlt : offset < Slice.len entry := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step with marks_mutant_at_spec entry offset start inside as ⟨found, hfound⟩
    have hdrop := values_drop entry offset.val (by scalar_tac)
    rw [hdrop] at hfound ⊢
    simp only [scan, ← hfound]
    cases found with
    | true => simp
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, false_or]
      step as ⟨byte, hbyte⟩
      step as ⟨next, hnext⟩
      refine WP.spec_mono (ih next _ (by scalar_tac) (by scalar_tac)) ?_
      intro r hr
      have slash : decide (byte = SEPARATOR) = decide ((entry.val[offset.val]'(by scalar_tac)).val = 47) := by
        rw [← hbyte]
        simp only [SEPARATOR, decide_eq_decide]
        constructor
        · intro h; simp [h]
        · intro h; exact UScalar.eq_of_val_eq (by simpa using h)
      rw [hr, hnext, slash]

/-- For every byte string, the extracted function terminates without a panic and answers whether one
of the `/`-separated segments marks a mutant entry. -/
theorem is_mutant_entry_bytes_iff (entry : Slice U8) :
    is_mutant_entry_bytes entry ⦃ r => (r = true ↔ IsMutantEntry (values entry)) ⦄ := by
  unfold is_mutant_entry_bytes
  refine WP.spec_mono (loop_scans entry _ 0#usize true rfl (by simp)) ?_
  intro r hr
  rw [hr, ← scan_entry]
  simp

/-- The rule accepts each documented form, at both ends of an ID and between empty segments. -/
theorem documented_mutants :
    IsMutantEntry (bytes "spec/mutant/Bug") ∧ IsMutantEntry (bytes "mutant/Bug") ∧
      IsMutantEntry (bytes "mutant") ∧ IsMutantEntry (bytes "spec/mutant") ∧
      IsMutantEntry (bytes "//mutant//") ∧ IsMutantEntry (bytes "spec/invariant_mutant/sink") ∧
      IsMutantEntry (bytes "spec/replay_rejects_each_mutant_noted") ∧
      IsMutantEntry (bytes "_rejects_each_mutant_") := by
  decide

/-- The rule rejects the empty ID, in-spec mutant names, longer and shorter names, and an infix that
a `/` cuts in two. -/
theorem documented_others :
    ¬ IsMutantEntry [] ∧ ¬ IsMutantEntry (bytes "/") ∧ ¬ IsMutantEntry (bytes "spec/stepMutantPanic") ∧
      ¬ IsMutantEntry (bytes "spec/mutantCatcher") ∧ ¬ IsMutantEntry (bytes "spec/ignorePathMutantTest") ∧
      ¬ IsMutantEntry (bytes "mutants/x") ∧ ¬ IsMutantEntry (bytes "xmutant/x") ∧
      ¬ IsMutantEntry (bytes "mutan/t") ∧ ¬ IsMutantEntry (bytes "invariant_mutant_x") ∧
      ¬ IsMutantEntry (bytes "a_rejects_each_mutant") ∧
      ¬ IsMutantEntry (bytes "a_rejects_each/_mutant_b") := by
  decide

end itf_cache_domain.MutantEntry
