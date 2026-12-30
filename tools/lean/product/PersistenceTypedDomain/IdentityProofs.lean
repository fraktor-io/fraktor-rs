import PersistenceTypedDomain.Types
import PersistenceTypedDomain.Funs

/-!
Refinement of `crates/persistence-typed/domain/specs/interface/persistence_id_contract.qnt`.

* `refusal_spec` translates `refusalOf` (invariants `reservedPartsAreRefused` and `blankIsRefused`).
* `id_layout_spec` and `replication_id_has_two_separators` translate `readParts` (invariant
  `partsComeFromTheText`).
* `written_replication_spec` translates `readReplication` (invariant `replicationHasThreeParts`).
* `joined_parts_are_read_back` and `joined_replica_is_read_back` translate `joinedPartsComeBack` and
  `replicasShareTheirEntity`.

An identifier is any list of bytes here, so the theorems also cover the empty text, texts of
separators only, and every number of separators.
-/

namespace PersistenceTypedDomain.IdentityProofs

open Aeneas Aeneas.Std Result fraktor_persistence_typed_domain
open identity.text_scan identity.id_layout identity.id_refusal identity.written_replication

/-- The default separator `|`. -/
def bar : U8 := 124#u8

private theorem separator_eq : SEPARATOR = bar := by simp [SEPARATOR, bar]

/-- `text` contains a separator that is not empty (`text.contains(separator)` behind
`separator.nonEmpty`). -/
def Reserved (text separator : List U8) : Prop := separator ≠ [] ∧ separator <:+: text

/-- `String.trim` leaves nothing. -/
def Blank (text : List U8) : Prop := ∀ u ∈ text, u.val ≤ 32

/-- `text` splits into the three parts `a`, `b`, and `c`, with `k` separators at its end. -/
def Splits (text a b c : List U8) (k : Nat) : Prop :=
  text = a ++ bar :: (b ++ bar :: (c ++ List.replicate k bar)) ∧
    bar ∉ a ∧ bar ∉ b ∧ bar ∉ c ∧ c ≠ []

/-! ### Scans of a text -/

private theorem drop_cut (a b : List U8) : (a ++ bar :: b).drop (a.length + 1) = b := by
  simp [List.drop_append]

private theorem separator_index_loop_spec (text : Slice U8) (index : Usize) :
    separator_index_loop text index ⦃ r => ∃ a rest, text.val.drop index.val = a ++ rest ∧ bar ∉ a ∧
      r.val = index.val + a.length ∧ (rest = [] ∨ ∃ b, rest = bar :: b) ⦄ := by
  unfold separator_index_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    rw [List.drop_eq_getElem_cons hi]
    apply WP.spec_bind (Slice.index_usize_spec text index hi)
    intro u hu
    rw [← hu, separator_eq]
    by_cases e : u = bar
    · simp only [e, ite_true, WP.spec_ok]
      exact ⟨[], _, rfl, by simp, by simp, .inr ⟨_, rfl⟩⟩
    · simp only [e, ite_false]
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = index.val + 1 := by scalar_tac
      refine WP.spec_mono (separator_index_loop_spec text next) ?_
      rintro r ⟨a, rest, h1, h2, h3, h4⟩
      refine ⟨u :: a, rest, by rw [← hn, h1]; rfl, ?_, ?_, h4⟩
      · simp only [List.mem_cons, not_or]
        exact ⟨fun c => e c.symm, h2⟩
      · simp only [List.length_cons]; scalar_tac
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp only [ci, ite_false, WP.spec_ok]
    exact ⟨[], [], by simp [List.drop_eq_nil_of_le (not_lt.mp hi)], by simp, by simp, .inl rfl⟩
termination_by text.val.length - index.val
decreasing_by scalar_tac

private theorem is_blank_loop_spec (text : Slice U8) (index : Usize) :
    is_blank_loop text index ⦃ r => r = true ↔ Blank (text.val.drop index.val) ⦄ := by
  unfold is_blank_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    rw [List.drop_eq_getElem_cons hi]
    apply WP.spec_bind (Slice.index_usize_spec text index hi)
    intro u hu
    rw [← hu]
    by_cases e : u > 32#u8
    · have : ¬ u.val ≤ 32 := by scalar_tac
      simp [e, Blank, this]
    · simp only [e, ite_false]
      have hle : u.val ≤ 32 := by scalar_tac
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = index.val + 1 := by scalar_tac
      refine WP.spec_mono (is_blank_loop_spec text next) ?_
      intro r hr
      rw [hr, hn]
      simp [Blank, hle]
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp [ci, Blank, List.drop_eq_nil_of_le (not_lt.mp hi)]
termination_by text.val.length - index.val
decreasing_by scalar_tac

/-- Blank means that `String.trim` leaves nothing (`PersistenceId.scala:159-160`). -/
theorem is_blank_spec (text : Slice U8) : is_blank text ⦃ r => r = true ↔ Blank text.val ⦄ := by
  simpa [is_blank] using is_blank_loop_spec text 0#usize

private theorem stands_at_loop_spec (text part : Slice U8) (place offset : Usize)
    (fits : place.val + part.val.length ≤ text.val.length) :
    stands_at_loop text part place offset ⦃ r =>
      r = true ↔ part.val.drop offset.val <+: text.val.drop (place.val + offset.val) ⦄ := by
  unfold stands_at_loop
  by_cases hi : offset.val < part.val.length
  · have ci : offset < Slice.len part := by scalar_tac
    simp only [ci, ite_true]
    apply WP.spec_bind (Usize.add_spec (by scalar_tac))
    intro i1 hi1
    have hv : i1.val = place.val + offset.val := by scalar_tac
    have hb : i1.val < text.val.length := by scalar_tac
    apply WP.spec_bind (Slice.index_usize_spec text i1 hb)
    intro u hu
    apply WP.spec_bind (Slice.index_usize_spec part offset hi)
    intro w hw
    rw [← hv, List.drop_eq_getElem_cons hi, List.drop_eq_getElem_cons hb, ← hu, ← hw,
      List.cons_prefix_cons]
    by_cases e : u = w
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false, true_and]
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = offset.val + 1 := by scalar_tac
      refine WP.spec_mono (stands_at_loop_spec text part place next fits) ?_
      intro r hr
      rw [hr, hn, hv, Nat.add_assoc]
    · have : (u != w) = true := by simpa using e
      have e' : ¬ w = u := fun c => e c.symm
      simp [this, e']
  · have ci : ¬ offset < Slice.len part := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi)]
termination_by part.val.length - offset.val
decreasing_by scalar_tac

private theorem stands_at_spec (text part : Slice U8) (place : Usize)
    (h : place.val ≤ text.val.length) :
    stands_at text part place ⦃ r => r = true ↔ part.val <+: text.val.drop place.val ⦄ := by
  unfold stands_at
  apply WP.spec_bind (Usize.sub_spec (by scalar_tac))
  intro i hi
  have hv : i.val + place.val = text.val.length := by scalar_tac
  by_cases c : Slice.len part > i
  · have : ¬ part.val <+: text.val.drop place.val := by
      intro p
      have := p.length_le
      rw [List.length_drop] at this
      scalar_tac
    simp [c, this]
  · simp only [c, ite_false]
    simpa using stands_at_loop_spec text part place 0#usize (by scalar_tac)

private theorem contains_loop_spec (text part : Slice U8) (place : Usize) (some_part : part.val ≠ [])
    (h : place.val ≤ text.val.length) :
    contains_separator_loop text part place ⦃ r =>
      r = true ↔ part.val <:+: text.val.drop place.val ⦄ := by
  unfold contains_separator_loop
  by_cases hi : place.val < text.val.length
  · have ci : place < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    apply WP.spec_bind (stands_at_spec text part place h)
    intro b hb
    rw [List.drop_eq_getElem_cons hi] at hb ⊢
    rw [List.infix_cons_iff]
    cases b with
    | true =>
      simp only [ite_true, WP.spec_ok, true_iff]
      exact .inl (hb.mp rfl)
    | false =>
      have no : ¬ part.val <+: text.val[place.val] :: text.val.drop (place.val + 1) :=
        fun p => absurd (hb.mpr p) (by simp)
      simp only [Bool.false_eq_true, ite_false]
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = place.val + 1 := by scalar_tac
      refine WP.spec_mono (contains_loop_spec text part next some_part (by scalar_tac)) ?_
      intro r hr
      rw [hr, hn]
      exact ⟨.inr, fun p => p.resolve_left no⟩
  · have ci : ¬ place < Slice.len text := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi), some_part]
termination_by text.val.length - place.val
decreasing_by scalar_tac

/-- Only a separator that is not empty is reserved, and it is found at every place of the text
(`PersistenceId.scala:61-65`). -/
theorem contains_separator_spec (text separator : Slice U8) :
    contains_separator text separator ⦃ r => r = true ↔ Reserved text.val separator.val ⦄ := by
  unfold contains_separator
  by_cases e : separator.val = []
  · have : core.slice.Slice.is_empty separator = ok true := by simp [core.slice.Slice.is_empty, e]
    simp [Reserved, e]
  · have : core.slice.Slice.is_empty separator = ok false := by simp [core.slice.Slice.is_empty, e]
    simp only [this, bind_ok, Bool.false_eq_true, ite_false]
    refine WP.spec_mono (contains_loop_spec text separator 0#usize e (by simp)) ?_
    intro r hr
    simpa [Reserved, e] using hr

/-! ### Joining parts -/

/-- The entity id is checked before the entity type hint, and the joined text before it is used
(`PersistenceId.scala:60-72,159-160`). -/
theorem refusal_spec (hint entity_id separator : Slice U8) :
    IdRefusal.of hint entity_id separator ⦃ r =>
      (r = some .EntityId ↔ Reserved entity_id.val separator.val) ∧
      (r = some .EntityTypeHint ↔
        ¬ Reserved entity_id.val separator.val ∧ Reserved hint.val separator.val) ∧
      (r = some .Blank ↔ ¬ Reserved entity_id.val separator.val ∧ ¬ Reserved hint.val separator.val ∧
        Blank (hint.val ++ separator.val ++ entity_id.val)) ∧
      (r = none ↔ ¬ Reserved entity_id.val separator.val ∧ ¬ Reserved hint.val separator.val ∧
        ¬ Blank (hint.val ++ separator.val ++ entity_id.val)) ⦄ := by
  have parts : Blank (hint.val ++ separator.val ++ entity_id.val) ↔
      Blank hint.val ∧ Blank separator.val ∧ Blank entity_id.val := by
    simp only [Blank, List.mem_append]
    constructor
    · intro h
      exact ⟨fun u m => h u (.inl (.inl m)), fun u m => h u (.inl (.inr m)), fun u m => h u (.inr m)⟩
    · rintro ⟨h1, h2, h3⟩ u ((m | m) | m)
      · exact h1 u m
      · exact h2 u m
      · exact h3 u m
  rw [parts]
  unfold IdRefusal.of
  apply WP.spec_bind (contains_separator_spec entity_id separator)
  intro b hb
  rw [← hb]
  cases b with
  | true => simp
  | false =>
    apply WP.spec_bind (contains_separator_spec hint separator)
    intro b1 hb1
    rw [← hb1]
    cases b1 with
    | true => simp
    | false =>
      apply WP.spec_bind (is_blank_spec hint)
      intro b2 hb2
      rw [← hb2]
      cases b2 with
      | false => simp
      | true =>
        apply WP.spec_bind (is_blank_spec separator)
        intro b3 hb3
        rw [← hb3]
        cases b3 with
        | false => simp
        | true =>
          apply WP.spec_bind (is_blank_spec entity_id)
          intro b4 hb4
          rw [← hb4]
          cases b4 <;> simp

/-! ### Reading parts -/

/-- What a layout says about the text (`PersistenceId.scala:123-145`). -/
def LayoutOf (text : List U8) : IdLayout → Prop
  | .Unique => bar ∉ text
  | .Entity s => ∃ a b, text = a ++ bar :: b ∧ bar ∉ a ∧ s.val = a.length ∧ text.count bar ≠ 2
  | .Replica f s => ∃ a b c, Splits text a b c 0 ∧ f.val = a.length ∧ s.val = a.length + 1 + b.length
  | .EmptyReplica => ∃ a b, text = a ++ bar :: (b ++ [bar]) ∧ bar ∉ a ∧ bar ∉ b

/-- The text is cut at its first separator. Only a text with exactly two separators is a replication id,
and one that ends with the second separator is refused, because `split` drops its empty third part. -/
theorem id_layout_spec (id : Slice U8) : IdLayout.of id ⦃ r => LayoutOf id.val r ⦄ := by
  unfold IdLayout.of
  apply WP.spec_bind (separator_index_loop_spec id 0#usize)
  rintro first ⟨a, rest, h1, ha, hf, hr⟩
  have hf : first.val = a.length := by simpa using hf
  have h1 : id.val = a ++ rest := by simpa using h1
  have hlen : id.val.length = a.length + rest.length := by rw [h1, List.length_append]
  by_cases c1 : first = Slice.len id
  · have : rest = [] := by
      apply List.eq_nil_of_length_eq_zero
      have : first.val = id.val.length := by simp [c1]
      scalar_tac
    simp [c1, LayoutOf, h1, this, ha]
  · simp only [c1, ite_false]
    have ne : first.val ≠ id.val.length := by
      intro e; exact c1 (UScalar.eq_of_val_eq (by simpa using e))
    obtain ⟨b, rfl⟩ : ∃ b, rest = bar :: b := by
      rcases hr with rfl | h
      · exact absurd (by simpa [hf] using hlen.symm) ne
      · exact h
    simp only [List.length_cons] at hlen
    apply WP.spec_bind (Usize.add_spec (by scalar_tac))
    intro i1 hi1
    have hi1 : i1.val = a.length + 1 := by scalar_tac
    apply WP.spec_bind (separator_index_loop_spec id i1)
    rintro second ⟨b1, rest2, h2, hb, hs, hr2⟩
    rw [hi1, h1, drop_cut] at h2
    have hlen2 : b.length = b1.length + rest2.length := by rw [h2, List.length_append]
    by_cases c2 : second = Slice.len id
    · have : rest2 = [] := by
        apply List.eq_nil_of_length_eq_zero
        have : second.val = id.val.length := by simp [c2]
        linarith
      subst this
      simp only [c2, ite_true, WP.spec_ok, LayoutOf]
      refine ⟨a, b, h1, ha, hf, ?_⟩
      rw [h1, h2]
      simp [List.count_append, List.count_eq_zero_of_not_mem ha, List.count_eq_zero_of_not_mem hb]
    · simp only [c2, ite_false]
      have ne2 : second.val ≠ id.val.length := by
        intro e; exact c2 (UScalar.eq_of_val_eq (by simpa using e))
      obtain ⟨c, rfl⟩ : ∃ c, rest2 = bar :: c := by
        rcases hr2 with rfl | h
        · exfalso; apply ne2; simp only [List.length_nil] at hlen2; linarith
        · exact h
      simp only [List.length_cons] at hlen2
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro i3 hi3
      have hi3 : i3.val = a.length + 1 + b1.length + 1 := by
        rw [hi3, hs, hi1]; rfl
      apply WP.spec_bind (separator_index_loop_spec id i3)
      rintro third ⟨c1', rest3, h3, hc, ht, hr3⟩
      have d : id.val.drop i3.val = c := by
        have : i3.val = a.length + 1 + (b1.length + 1) := by rw [hi3]; ring
        rw [this, ← List.drop_drop, h1, drop_cut, h2, drop_cut]
      rw [d] at h3
      have hlen3 : c.length = c1'.length + rest3.length := by rw [h3, List.length_append]
      by_cases c3 : third < Slice.len id
      · simp only [c3, ite_true, WP.spec_ok, LayoutOf]
        obtain ⟨e, rfl⟩ : ∃ e, rest3 = bar :: e := by
          rcases hr3 with rfl | h
          · have inside : third.val < id.val.length := by simpa using c3
            simp only [List.length_nil] at hlen3
            exact absurd inside (by linarith)
          · exact h
        refine ⟨a, b, h1, ha, hf, ?_⟩
        rw [h1, h2, h3]
        simp [List.count_append, List.count_eq_zero_of_not_mem ha, List.count_eq_zero_of_not_mem hb,
          List.count_eq_zero_of_not_mem hc]
      · have r3 : rest3 = [] := by
          have over : id.val.length ≤ third.val := by simpa using c3
          exact List.eq_nil_of_length_eq_zero (by linarith)
        subst r3
        have h3 : c = c1' := by simpa using h3
        subst h3
        simp only [c3, ite_false]
        by_cases c4 : i3 = Slice.len id
        · have : c = [] := by
            apply List.eq_nil_of_length_eq_zero
            have : i3.val = id.val.length := by simp [c4]
            linarith
          subst this
          simp only [c4, ite_true, WP.spec_ok, LayoutOf]
          exact ⟨a, b1, by rw [h1, h2], ha, hb⟩
        · have : c ≠ [] := by
            rintro rfl
            apply c4
            have whole : i3.val = id.val.length := by
              simp only [List.length_nil] at hlen2
              linarith
            exact UScalar.eq_of_val_eq (by simpa using whole)
          simp only [c4, ite_false, WP.spec_ok, LayoutOf, Splits]
          exact ⟨a, b1, c, ⟨by rw [h1, h2]; simp, ha, hb, hc, this⟩, hf, by linarith⟩

/-- `ReplicationId.isReplicationId` counts exactly two separators (`ReplicationId.scala:24-26`). -/
theorem replication_id_has_two_separators (id : Slice U8) :
    IdLayout.of id ⦃ r =>
      id.val.count bar = 2 ↔ r = .EmptyReplica ∨ ∃ f s, r = .Replica f s ⦄ := by
  refine WP.spec_mono (id_layout_spec id) ?_
  intro r h
  cases r with
  | Unique => simp [List.count_eq_zero_of_not_mem h]
  | Entity s =>
    obtain ⟨_, _, _, _, _, h⟩ := h
    simp [h]
  | Replica f s =>
    obtain ⟨a, b, c, ⟨h, ha, hb, hc, _⟩, _⟩ := h
    simp [h, List.count_append, List.count_eq_zero_of_not_mem ha, List.count_eq_zero_of_not_mem hb,
      List.count_eq_zero_of_not_mem hc]
  | EmptyReplica =>
    obtain ⟨a, b, h, ha, hb⟩ := h
    simp [h, List.count_append, List.count_eq_zero_of_not_mem ha, List.count_eq_zero_of_not_mem hb]

private theorem same_cut {a b c d : List U8} (h : a ++ bar :: b = c ++ bar :: d) (ha : bar ∉ a)
    (hc : bar ∉ c) : a = c ∧ b = d := by
  induction a generalizing c with
  | nil =>
    cases c with
    | nil => simpa using h
    | cons u c =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (by simp [h.1]) hc
  | cons u a ih =>
    cases c with
    | nil =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (by simp [h.1]) ha
    | cons w c =>
      simp only [List.cons_append, List.cons.injEq] at h
      have := ih h.2 (fun m => ha (List.mem_cons_of_mem _ m)) (fun m => hc (List.mem_cons_of_mem _ m))
      exact ⟨by rw [h.1, this.1], this.2⟩

private theorem reserved_bar (text separator : List U8) (h : separator = [bar]) :
    Reserved text separator ↔ bar ∈ text := by
  simp [Reserved, h, List.singleton_infix_iff]

/-- Two parts that the default separator joins are read back unchanged, also when they are empty
(`PersistenceIdSpec.scala:61-65,74-87`). -/
theorem joined_parts_are_read_back (hint entity_id separator id : Slice U8)
    (default : separator.val = [bar])
    (accepted : IdRefusal.of hint entity_id separator = ok none)
    (joined : id.val = hint.val ++ separator.val ++ entity_id.val) :
    IdLayout.of id ⦃ r => ∃ s, r = .Entity s ∧ id.val.take s.val = hint.val ∧
      id.val.drop (s.val + 1) = entity_id.val ⦄ := by
  have free := refusal_spec hint entity_id separator
  rw [accepted, WP.spec_ok] at free
  obtain ⟨h1, h2, _⟩ := free.2.2.2.mp rfl
  rw [reserved_bar _ _ default] at h1 h2
  have joined : id.val = hint.val ++ bar :: entity_id.val := by rw [joined, default]; simp
  have one : id.val.count bar = 1 := by
    rw [joined]
    simp [List.count_append, List.count_eq_zero_of_not_mem h1, List.count_eq_zero_of_not_mem h2]
  refine WP.spec_mono (WP.spec_and (id_layout_spec id) (replication_id_has_two_separators id)) ?_
  rintro r ⟨h, two⟩
  rw [one] at two
  cases r with
  | Unique => exact absurd (by rw [joined]; simp) h
  | Entity s =>
    obtain ⟨a, b, hab, ha, hs, _⟩ := h
    obtain ⟨rfl, rfl⟩ := same_cut (joined.symm.trans hab) h2 ha
    exact ⟨s, rfl, by rw [hs, joined]; simp, by rw [hs, joined, drop_cut]⟩
  | Replica f s => simp at two
  | EmptyReplica => simp at two

/-- The identifier of a replica names the entity that its replicas share
(`ReplicationId.scala:55-57`, `PersistenceIdSpec.scala:67-72,89-94`). Only an empty replica id is not
read back. -/
theorem joined_replica_is_read_back (id : Slice U8) (type_name entity_id replica : List U8)
    (h1 : bar ∉ type_name) (h2 : bar ∉ entity_id) (h3 : bar ∉ replica)
    (joined : id.val = type_name ++ bar :: (entity_id ++ bar :: replica)) :
    IdLayout.of id ⦃ r =>
      (replica = [] ↔ r = .EmptyReplica) ∧
      (replica ≠ [] → ∃ f s, r = .Replica f s ∧ f.val = type_name.length ∧
        s.val = type_name.length + 1 + entity_id.length) ⦄ := by
  have count : id.val.count bar = 2 := by
    rw [joined]
    simp [List.count_append, List.count_eq_zero_of_not_mem h1, List.count_eq_zero_of_not_mem h2,
      List.count_eq_zero_of_not_mem h3]
  refine WP.spec_mono (id_layout_spec id) ?_
  intro r h
  cases r with
  | Unique => rw [List.count_eq_zero_of_not_mem h] at count; simp at count
  | Entity s =>
    obtain ⟨_, _, _, _, _, no⟩ := h
    exact absurd count no
  | Replica f s =>
    obtain ⟨a, b, c, ⟨hab, ha, hb, hc, some_c⟩, hf, hs⟩ := h
    simp only [List.replicate_zero, List.append_nil] at hab
    obtain ⟨rfl, e⟩ := same_cut (joined.symm.trans hab) h1 ha
    obtain ⟨rfl, rfl⟩ := same_cut e h2 hb
    exact ⟨by simp [some_c], fun _ => ⟨f, s, rfl, hf, hs⟩⟩
  | EmptyReplica =>
    obtain ⟨a, b, hab, ha, hb⟩ := h
    obtain ⟨rfl, e⟩ := same_cut (joined.symm.trans hab) h1 ha
    obtain ⟨rfl, rfl⟩ := same_cut e h2 hb
    simp

private theorem length_loop_spec (text : Slice U8) (length : Usize)
    (h : length.val ≤ text.val.length) :
    length_without_last_separators_loop text length ⦃ r => ∃ k, r.val + k = length.val ∧
      text.val.take length.val = text.val.take r.val ++ List.replicate k bar ∧
      (r.val = 0 ∨ ∃ l u, text.val.take r.val = l ++ [u] ∧ u ≠ bar) ⦄ := by
  unfold length_without_last_separators_loop
  by_cases hi : length > 0#usize
  · simp only [hi, ite_true]
    apply WP.spec_bind (Usize.sub_spec (by scalar_tac))
    intro i hi'
    have hl : length.val = i.val + 1 := by scalar_tac
    clear hi'
    have shorter : i.val < length.val := by rw [hl]; exact Nat.lt_succ_self _
    have bound : i.val < text.val.length := by scalar_tac
    apply WP.spec_bind (Slice.index_usize_spec text i bound)
    intro u hu
    have grown : text.val.take length.val = text.val.take i.val ++ [u] := by
      rw [hl, List.take_succ_eq_append_getElem bound, hu]
    rw [separator_eq]
    by_cases e : u = bar
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false]
      refine WP.spec_mono (length_loop_spec text i (by scalar_tac)) ?_
      rintro r ⟨k, h1, h2, h3⟩
      refine ⟨k + 1, by scalar_tac, ?_, h3⟩
      rw [grown, h2, e, List.replicate_succ', List.append_assoc]
    · have : (u != bar) = true := by simpa using e
      simp only [this, ite_true, WP.spec_ok]
      exact ⟨0, by simp, by simp, .inr ⟨_, u, grown, e⟩⟩
  · have : length.val = 0 := by scalar_tac
    simp only [hi, ite_false, WP.spec_ok]
    exact ⟨0, by simp, by simp, .inl this⟩
termination_by length.val
decreasing_by exact shorter

/-- `split` drops all empty parts at the end (`ReplicationId.scala:18-19`). -/
private theorem written_end_spec (text : Slice U8) :
    length_without_last_separators text ⦃ r => ∃ k, r.val + k = text.val.length ∧
      text.val = text.val.take r.val ++ List.replicate k bar ∧
      (r.val = 0 ∨ ∃ l u, text.val.take r.val = l ++ [u] ∧ u ≠ bar) ⦄ := by
  unfold length_without_last_separators
  refine WP.spec_mono (length_loop_spec text (Slice.len text) (by simp)) ?_
  rintro r ⟨k, h1, h2, h3⟩
  exact ⟨k, by simpa using h1, by simpa using h2, h3⟩

private theorem same_kept {l m : List U8} {u w : U8} {j k : Nat} (hu : u ≠ bar) (hw : w ≠ bar)
    (h : l ++ [u] ++ List.replicate j bar = m ++ [w] ++ List.replicate k bar) :
    l ++ [u] = m ++ [w] := by
  induction j generalizing k with
  | zero =>
    cases k with
    | zero => simpa only [List.replicate_zero, List.append_nil] using h
    | succ k =>
      rw [List.replicate_succ', ← List.append_assoc, List.replicate_zero, List.append_nil] at h
      have := (List.append_inj' h rfl).2
      exact absurd (List.cons.inj this).1 hu
  | succ j ih =>
    cases k with
    | zero =>
      rw [List.replicate_succ', ← List.append_assoc, List.replicate_zero, List.append_nil] at h
      have := (List.append_inj' h rfl).2
      exact absurd (List.cons.inj this).1.symm hw
    | succ k =>
      rw [List.replicate_succ', List.replicate_succ', ← List.append_assoc, ← List.append_assoc] at h
      exact ih (List.append_inj' h rfl).1

private theorem cut_is_first {a rest a' b' : List U8} (h : a ++ rest = a' ++ bar :: b') (ha : bar ∉ a)
    (ha' : bar ∉ a') (hr : rest = [] ∨ ∃ b, rest = bar :: b) : a = a' ∧ rest = bar :: b' := by
  rcases hr with rfl | ⟨b, rfl⟩
  · rw [List.append_nil] at h
    exact absurd (by rw [h]; simp) ha
  · obtain ⟨h1, h2⟩ := same_cut h ha ha'
    exact ⟨h1, by rw [h2]⟩

/-- The place after the last part does not depend on how the text is split. -/
private theorem split_end {text a b c : List U8} {k j e : Nat} (split : Splits text a b c k)
    (bound : e + j = text.length) (kept : text = text.take e ++ List.replicate j bar)
    (last : e = 0 ∨ ∃ l u, text.take e = l ++ [u] ∧ u ≠ bar) :
    e = a.length + 1 + b.length + 1 + c.length := by
  obtain ⟨h, _, _, hc, some_c⟩ := split
  obtain ⟨m, w, rfl⟩ : ∃ m w, c = m ++ [w] := ⟨_, _, (List.dropLast_append_getLast some_c).symm⟩
  have hw : w ≠ bar := fun e => hc (by simp [e])
  rcases last with rfl | ⟨l, u, h1, hu⟩
  · rw [List.take_zero, List.nil_append] at kept
    have : w ∈ text := by rw [h]; simp
    rw [kept] at this
    exact absurd (List.eq_of_mem_replicate this) hw
  · have e1 : text = (a ++ bar :: (b ++ bar :: m)) ++ [w] ++ List.replicate k bar := by
      rw [h]; simp [List.append_assoc]
    rw [h1] at kept
    have same := same_kept hu hw (kept.symm.trans e1)
    have len := congrArg List.length same
    rw [← h1, List.length_take, Nat.min_eq_left (by linarith)] at len
    rw [len]
    simp only [List.length_append, List.length_cons, List.length_nil]
    ring

/-- `ReplicationId.fromString` accepts exactly the texts with three parts, whose third part is not empty,
and any number of separators after it, and it returns these parts (`ReplicationId.scala:18-22`). -/
theorem written_replication_spec (id : Slice U8) :
    WrittenReplication.of id ⦃ r =>
      (∀ a b c k, Splits id.val a b c k → ∃ w, r = some w ∧ w.first.val = a.length ∧
        w.second.val = a.length + 1 + b.length ∧ w.«end».val = a.length + 1 + b.length + 1 + c.length) ∧
      (r ≠ none → ∃ a b c k, Splits id.val a b c k) ⦄ := by
  have limit : ∀ u : Usize, u.val ≤ Usize.max := fun u => by scalar_tac
  unfold WrittenReplication.of
  apply WP.spec_bind (written_end_spec id)
  rintro stop ⟨j, bound, kept, last⟩
  have whole := fun a b c k (split : Splits id.val a b c k) => split_end split bound kept last
  apply WP.spec_bind (separator_index_loop_spec id 0#usize)
  rintro first ⟨a, rest, h1, ha, hf, hr⟩
  have hf : first.val = a.length := by simpa using hf
  have h1 : id.val = a ++ rest := by simpa using h1
  have cut1 := fun a' b' c' k' (split : Splits id.val a' b' c' k') =>
    cut_is_first (h1.symm.trans split.1) ha split.2.1 hr
  by_cases c1 : first ≥ stop
  · have c1 : stop.val ≤ first.val := c1
    simp only [show first ≥ stop from c1, ite_true, WP.spec_ok]
    refine ⟨fun a' b' c' k' split => ?_, fun no => absurd rfl no⟩
    have e := whole _ _ _ _ split
    rw [(cut1 _ _ _ _ split).1] at hf
    exact absurd c1 (by linarith)
  · have c1' : first.val < stop.val := not_le.mp c1
    simp only [c1, ite_false]
    apply WP.spec_bind (Usize.add_spec (by simpa using Nat.le_trans c1' (limit stop)))
    intro i hi
    have hi : i.val = a.length + 1 := by rw [hi, hf]; rfl
    have hlen : id.val.length = a.length + rest.length := by rw [h1, List.length_append]
    obtain ⟨b, rfl⟩ : ∃ b, rest = bar :: b := by
      rcases hr with rfl | h
      · rw [List.length_nil] at hlen; exact absurd c1' (by linarith)
      · exact h
    apply WP.spec_bind (separator_index_loop_spec id i)
    rintro second ⟨b1, rest2, h2, hb, hs, hr2⟩
    rw [hi, h1, drop_cut] at h2
    rw [hi] at hs
    have cut2 := fun a' b' c' k' (split : Splits id.val a' b' c' k') =>
      cut_is_first (h2.symm.trans (List.cons.inj (cut1 _ _ _ _ split).2).2) hb split.2.2.1 hr2
    by_cases c2 : second ≥ stop
    · have c2' : stop.val ≤ second.val := c2
      simp only [c2, ite_true, WP.spec_ok]
      refine ⟨fun a' b' c' k' split => ?_, fun no => absurd rfl no⟩
      have e := whole _ _ _ _ split
      rw [(cut1 _ _ _ _ split).1, (cut2 _ _ _ _ split).1] at hs
      exact absurd c2' (by linarith)
    · have c2' : second.val < stop.val := not_le.mp c2
      simp only [c2, ite_false]
      apply WP.spec_bind (Usize.add_spec (by simpa using Nat.le_trans c2' (limit stop)))
      intro i1 hi1
      have hi1 : i1.val = a.length + 1 + (b1.length + 1) := by rw [hi1, hs]; rfl
      have hlen2 : b.length = b1.length + rest2.length := by rw [h2, List.length_append]
      rw [List.length_cons] at hlen
      obtain ⟨c, rfl⟩ : ∃ c, rest2 = bar :: c := by
        rcases hr2 with rfl | h
        · rw [List.length_nil] at hlen2; exact absurd c2' (by linarith)
        · exact h
      rw [List.length_cons] at hlen2
      apply WP.spec_bind (separator_index_loop_spec id i1)
      rintro third ⟨c1s, rest3, h3, hc, ht, hr3⟩
      rw [hi1, ← List.drop_drop, h1, drop_cut, h2, drop_cut] at h3
      rw [hi1] at ht
      by_cases c3 : third < stop
      · have c3' : third.val < stop.val := c3
        simp only [c3, ite_true, WP.spec_ok]
        refine ⟨fun a' b' c' k' split => ?_, fun no => absurd rfl no⟩
        have e := whole _ _ _ _ split
        have g1 := (cut1 _ _ _ _ split).1
        obtain ⟨g2, g3⟩ := cut2 _ _ _ _ split
        have g3 := (List.cons.inj g3).2
        have longer : c'.length ≤ c1s.length := by
          rcases hr3 with rfl | ⟨d, rfl⟩
          · rw [List.append_nil] at h3
            rw [← h3, g3, List.length_append]
            exact Nat.le_add_right _ _
          · cases k' with
            | zero =>
              rw [List.replicate_zero, List.append_nil] at g3
              exact absurd (by rw [← g3, h3]; simp) split.2.2.2.1
            | succ k' =>
              rw [List.replicate_succ] at g3
              rw [(same_cut (h3.symm.trans g3) hc split.2.2.2.1).1]
        rw [g1, g2] at ht
        exact absurd c3' (by linarith)
      · have c3' : stop.val ≤ third.val := not_lt.mp c3
        simp only [c3, ite_false, WP.spec_ok]
        refine ⟨fun a' b' c' k' split => ⟨_, rfl, ?_, ?_, whole _ _ _ _ split⟩, fun _ => ?_⟩
        · rw [hf, (cut1 _ _ _ _ split).1]
        · rw [hs, (cut1 _ _ _ _ split).1, (cut2 _ _ _ _ split).1]
        · obtain ⟨m, hm⟩ : ∃ m, stop.val = (a ++ bar :: (b1 ++ [bar])).length + m := by
            refine Nat.exists_eq_add_of_le ?_
            simp only [List.length_append, List.length_cons, List.length_nil]
            linarith
          have text : id.val = (a ++ bar :: (b1 ++ [bar])) ++ c := by rw [h1, h2]; simp
          have head : id.val.take stop.val = (a ++ bar :: (b1 ++ [bar])) ++ c.take m := by
            rw [hm, text, List.take_length_add_append]
          have short : m ≤ c1s.length := by
            simp only [List.length_append, List.length_cons, List.length_nil] at hm
            linarith
          refine ⟨a, b1, c.take m, j, ?_, ha, hb, ?_, ?_⟩
          · rw [kept, head]; simp [List.append_assoc]
          · rw [h3, List.take_append_of_le_length short]
            exact fun m => hc (List.mem_of_mem_take m)
          · intro none_left
            rcases last with z | ⟨l, u, h, hu⟩
            · rw [z] at c1'; exact absurd c1' (Nat.not_lt_zero _)
            · rw [head, none_left, List.append_nil, ← List.cons_append, ← List.append_assoc] at h
              exact hu (List.cons.inj (List.append_inj' h rfl).2).1.symm

end PersistenceTypedDomain.IdentityProofs
