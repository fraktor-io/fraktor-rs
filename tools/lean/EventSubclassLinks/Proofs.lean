import HeavyQueueGuard
/-
Proofs that `declare` keeps the invariants of
`crates/fraktor-actor-typed/specs/typed_event_subclass_links.qnt` (#431).

| `typed_event_subclass_links.qnt` | theorem                  |
|----------------------------------|--------------------------|
| `added`                          | `mem_added`              |
| `declare`                        | `mem_declare`            |
| `noSelfRoute`                    | `declare_noSelfRoute`    |
| `directRouted`                   | `declare_directRouted`   |
| `transitive`                     | `declare_transitive`     |
| `witnessed`                      | `declare_witnessed`      |
| `recipesValid`                   | `added_recipesValid`     |
| `invariant`                      | `declare_invariant`      |

The refinements `declare_refines` and `reaches_refines` show that the Rust
`SubclassLinks::declare` and `SubclassLinks::reaches`, extracted by Charon and Aeneas to
`EventSubclassLinks.Generated`, compute `added` and `declare` of the model and the route
membership, for any class type whose `PartialEq` agrees with equality.
-/
import Aesop
import EventSubclassLinks.Generated
import EventSubclassLinks.Spec

namespace EventSubclassLinks.Proofs

open EventSubclassLinks.Spec

variable {α : Type} [DecidableEq α]

theorem mem_belows (rs : List (Route α)) (c x : α) (b : Bool) :
    (x, b) ∈ belows rs c ↔ (x = c ∧ b = false) ∨ ((x, c) ∈ rs ∧ b = true) := by
  simp only [belows, List.mem_cons, List.mem_map, List.mem_filter, Prod.mk.injEq, beq_iff_eq]
  aesop

theorem mem_aboves (rs : List (Route α)) (p y : α) (b : Bool) :
    (y, b) ∈ aboves rs p ↔ (y = p ∧ b = false) ∨ ((p, y) ∈ rs ∧ b = true) := by
  simp only [aboves, List.mem_cons, List.mem_map, List.mem_filter, Prod.mk.injEq, beq_iff_eq]
  aesop

/-- A declaration adds a route from each class in `belows` to each class in
`aboves`, other than a class to itself and a route that exists. -/
theorem mem_added (rs : List (Route α)) (c p : α) (hcp : c ≠ p) (a : Added α) :
    a ∈ added rs c p ↔
      (a.src, a.below) ∈ belows rs c ∧ (a.dst, a.above) ∈ aboves rs p ∧ a.src ≠ a.dst ∧ (a.src, a.dst) ∉ rs := by
  obtain ⟨s, d, bl, ab⟩ := a
  unfold added
  simp only [hcp, ↓reduceIte]
  simp only [List.mem_filter, List.mem_flatMap, List.mem_map, Bool.and_eq_true, bne_iff_ne, ne_eq,
    Bool.not_eq_true', decide_eq_false_iff_not]
  constructor
  · rintro ⟨⟨⟨b1, b2⟩, hb, ⟨a1, a2⟩, ha, he⟩, hne, hnot⟩
    simp only [Added.mk.injEq] at he
    obtain ⟨rfl, rfl, rfl, rfl⟩ := he
    exact ⟨hb, ha, hne, hnot⟩
  · rintro ⟨hb, ha, hne, hnot⟩
    exact ⟨⟨(s, bl), hb, (d, ab), ha, rfl⟩, hne, hnot⟩

/-- A declaration adds exactly the routes from a class that reaches `child`
to a class `parent` reaches, other than a class to itself. -/
theorem mem_declare (rs : List (Route α)) (c p x y : α) :
    (x, y) ∈ declare rs c p ↔
      (x, y) ∈ rs ∨ (c ≠ p ∧ x ≠ y ∧ (x = c ∨ (x, c) ∈ rs) ∧ (y = p ∨ (p, y) ∈ rs)) := by
  unfold declare
  rw [List.mem_append]
  by_cases hcp : c = p
  · simp [added, hcp]
  constructor
  · rintro (h | h)
    · exact Or.inl h
    · obtain ⟨⟨s, d, bl, ab⟩, ha, he⟩ := List.mem_map.mp h
      simp only [Prod.mk.injEq] at he
      obtain ⟨rfl, rfl⟩ := he
      obtain ⟨hb, habv, hne, -⟩ := (mem_added rs c p hcp _).mp ha
      rw [mem_belows] at hb
      rw [mem_aboves] at habv
      refine Or.inr ⟨hcp, hne, ?_, ?_⟩
      · rcases hb with ⟨h, -⟩ | ⟨h, -⟩
        · exact Or.inl h
        · exact Or.inr h
      · rcases habv with ⟨h, -⟩ | ⟨h, -⟩
        · exact Or.inl h
        · exact Or.inr h
  · rintro (h | ⟨-, hxy, hx, hy⟩)
    · exact Or.inl h
    · by_cases hin : (x, y) ∈ rs
      · exact Or.inl hin
      · refine Or.inr (List.mem_map.mpr ⟨⟨x, y, decide (x ≠ c), decide (y ≠ p)⟩, ?_, rfl⟩)
        refine (mem_added rs c p hcp _).mpr ⟨?_, ?_, hxy, hin⟩
        · rw [mem_belows]
          by_cases hxc : x = c
          · exact Or.inl ⟨hxc, by simp [hxc]⟩
          · exact Or.inr ⟨hx.resolve_left hxc, by simp [hxc]⟩
        · rw [mem_aboves]
          by_cases hyp : y = p
          · exact Or.inl ⟨hyp, by simp [hyp]⟩
          · exact Or.inr ⟨hy.resolve_left hyp, by simp [hyp]⟩

theorem declare_noSelfRoute (rs : List (Route α)) (c p : α) (h : NoSelfRoute rs) :
    NoSelfRoute (declare rs c p) := by
  rintro ⟨x, y⟩ hr
  rcases (mem_declare rs c p x y).mp hr with hr | ⟨-, hne, -, -⟩
  · exact h _ hr
  · exact hne

theorem declare_directRouted (ds rs : List (Route α)) (c p : α) (h : DirectRouted ds rs) :
    DirectRouted ((c, p) :: ds) (declare rs c p) := by
  rintro ⟨x, y⟩ hd hne
  rw [mem_declare]
  rcases List.mem_cons.mp hd with he | hd
  · simp only [Prod.mk.injEq] at he
    obtain ⟨rfl, rfl⟩ := he
    exact Or.inr ⟨hne, hne, Or.inl rfl, Or.inl rfl⟩
  · exact Or.inl (h _ hd hne)

theorem declare_transitive (rs : List (Route α)) (c p : α) (h : Transitive rs) :
    Transitive (declare rs c p) := by
  intro a b d hab hbd had
  rw [mem_declare] at hab hbd ⊢
  rcases hab with hab | ⟨hcp, -, ha, hb⟩ <;> rcases hbd with hbd | ⟨hcp', -, hb', hd⟩
  · exact Or.inl (h a b d hab hbd had)
  · refine Or.inr ⟨hcp', had, ?_, hd⟩
    rcases hb' with rfl | hbc
    · exact Or.inr hab
    · by_cases hac : a = c
      · exact Or.inl hac
      · exact Or.inr (h a b c hab hbc hac)
  · refine Or.inr ⟨hcp, had, ha, ?_⟩
    rcases hb with rfl | hpb
    · exact Or.inr hbd
    · by_cases hpd : p = d
      · exact Or.inl hpd.symm
      · exact Or.inr (h p b d hpb hbd hpd)
  · exact Or.inr ⟨hcp, had, ha, hd⟩

theorem declare_witnessed (ds rs : List (Route α)) (c p : α) (h : Witnessed ds rs) :
    Witnessed ((c, p) :: ds) (declare rs c p) := by
  rintro ⟨x, y⟩ hr
  have old : ∀ r, r ∈ rs → r ∈ declare rs c p := fun r hr => List.mem_append_left _ hr
  rcases (mem_declare rs c p x y).mp hr with hr | ⟨hcp, hxy, hx, hy⟩
  · obtain ⟨d, hd, h1, h2⟩ := h _ hr
    exact ⟨d, List.mem_cons_of_mem _ hd, h1, h2.imp id (old _)⟩
  · rcases hx with rfl | hxc
    · exact ⟨(x, p), List.mem_cons_self, rfl, hy.imp Eq.symm (old _)⟩
    · obtain ⟨⟨m, n⟩, hd, h1, h2⟩ := h _ hxc
      simp only at h1 h2
      subst h1
      refine ⟨(m, n), List.mem_cons_of_mem _ hd, rfl, ?_⟩
      by_cases hny : n = y
      · exact Or.inl hny
      · exact Or.inr ((mem_declare rs c p n y).mpr (Or.inr ⟨hcp, hny, h2, hy⟩))

theorem added_recipesValid (rs : List (Route α)) (c p : α) (h : NoSelfRoute rs) :
    RecipesValid c p (added rs c p) := by
  intro a ha
  by_cases hcp : c = p
  · simp [added, hcp] at ha
  obtain ⟨hb, habv, -, -⟩ := (mem_added rs c p hcp a).mp ha
  rw [mem_belows] at hb
  rw [mem_aboves] at habv
  constructor
  · rcases hb with ⟨hs, hbl⟩ | ⟨hs, hbl⟩
    · exact ⟨fun _ => hs, fun _ => hbl⟩
    · refine ⟨fun hf => by simp [hbl] at hf, fun hsc => ?_⟩
      exact absurd (by simpa [hsc] using hs) (fun hc => h (c, c) hc rfl)
  · rcases habv with ⟨hd, hab⟩ | ⟨hd, hab⟩
    · exact ⟨fun _ => hd, fun _ => hab⟩
    · refine ⟨fun hf => by simp [hab] at hf, fun hdp => ?_⟩
      exact absurd (by simpa [hdp] using hd) (fun hp => h (p, p) hp rfl)

theorem declare_invariant (ds rs : List (Route α)) (c p : α) (h : Invariant ds rs) :
    Invariant ((c, p) :: ds) (declare rs c p) := by
  obtain ⟨hn, hd, ht, hw⟩ := h
  exact ⟨declare_noSelfRoute rs c p hn, declare_directRouted ds rs c p hd, declare_transitive rs c p ht,
    declare_witnessed ds rs c p hw⟩

theorem empty_invariant : Invariant ([] : List (Route α)) [] := by
  refine ⟨?_, ?_, ?_, ?_⟩ <;> simp [NoSelfRoute, DirectRouted, Transitive, Witnessed]


/-! ## Refinement of the extracted `SubclassLinks`

The theorems below show that the Rust functions extracted to `EventSubclassLinks.Generated`
compute the model: `declare` returns `added` and leaves `declare` as the routes, and `reaches`
answers route membership. They assume the class type's `PartialEq` agrees with equality. -/

section Refinement

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain

variable {K : Type} [DecidableEq K] (copy : core.marker.Copy K) (inst : core.cmp.Eq K)

/-- The model of an extracted route. -/
def toAdded (r : eventstream.subclass_route.SubclassRoute K) : Added K := ⟨r.from, r.to, r.below, r.above⟩

/-- The route an extracted declaration records for an added route. -/
def endpoints (r : eventstream.subclass_route.SubclassRoute K) : Route K := (r.from, r.to)

/-- Whether the route from `f` to `a.1` is new in `rs` and not from a class to itself. -/
def isNew (rs : List (Route K)) (f : K) (a : K × Bool) : Bool := f != a.1 && !decide ((f, a.1) ∈ rs)

/-- The routes `add_from` adds from `f` to each of `abv`. -/
def fromRoutes (rs : List (Route K)) (f : K) (below : Bool) (abv : List (K × Bool)) :
    List (eventstream.subclass_route.SubclassRoute K) :=
  (abv.filter (isNew rs f)).map fun a => ⟨f, a.1, below, a.2⟩

theorem has_route_loop_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (f t : K) :
    ∀ (n : Nat) (i : Usize), self.routes.length - i.val = n → i.val ≤ self.routes.length →
      eventstream.subclass_links.SubclassLinks.has_route_loop copy inst self f t i ⦃ b =>
        b = decide ((f, t) ∈ self.routes.val.drop i.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn hle
    rw [eventstream.subclass_links.SubclassLinks.has_route_loop]
    have hPast : ¬ (i < alloc.vec.Vec.len self.routes) := by scalar_tac
    have hDrop : self.routes.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop]
  | succ k ih =>
    intro i hn hle
    rw [eventstream.subclass_links.SubclassLinks.has_route_loop]
    have hIn : i < alloc.vec.Vec.len self.routes := by scalar_tac
    have hi : i.val < self.routes.val.length := by scalar_tac
    have hDrop : self.routes.val.drop i.val = self.routes.val[i.val] :: self.routes.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hi
    simp only [hIn, ↓reduceIte, alloc.vec.Vec.index_slice_index]
    step as ⟨rf, rt, hr⟩
    simp only [hEq, bind_ok]
    by_cases hf : rf = f
    · by_cases ht : rt = t
      · simp only [hf, ht, decide_true, ↓reduceIte, WP.spec_ok, hDrop, List.mem_cons]
        simp [← hr, hf, ht]
      · simp only [hf, decide_true, ↓reduceIte, ht, decide_false, Bool.false_eq_true]
        step as ⟨i1, hi1⟩
        apply WP.spec_mono (ih i1 (by scalar_tac) (by scalar_tac))
        intro b hb
        rw [hb, hDrop, hi1]
        simp only [← hr, List.mem_cons, Prod.mk.injEq]
        aesop
    · simp only [hf, decide_false, Bool.false_eq_true, ↓reduceIte]
      step as ⟨i1, hi1⟩
      apply WP.spec_mono (ih i1 (by scalar_tac) (by scalar_tac))
      intro b hb
      rw [hb, hDrop, hi1]
      simp only [← hr, List.mem_cons, Prod.mk.injEq]
      aesop

theorem has_route_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (f t : K) :
    eventstream.subclass_links.SubclassLinks.has_route copy inst self f t ⦃ b =>
      b = decide ((f, t) ∈ self.routes.val) ⦄ := by
  unfold eventstream.subclass_links.SubclassLinks.has_route
  apply WP.spec_mono (has_route_loop_refines copy inst hEq self f t _ 0#usize rfl (by simp))
  intro b hb
  simpa using hb

theorem belows_loop_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (child : K) :
    ∀ (n : Nat) (acc : alloc.vec.Vec (K × Bool)) (i : Usize), self.routes.length - i.val = n →
      i.val ≤ self.routes.length → acc.length + n < Usize.max →
      eventstream.subclass_links.SubclassLinks.belows_loop copy inst self child acc i ⦃ out =>
        out.val = acc.val ++ ((self.routes.val.drop i.val).filter (fun r => r.2 == child)).map
          (fun r => (r.1, true)) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro acc i hn hle _
    rw [eventstream.subclass_links.SubclassLinks.belows_loop]
    have hPast : ¬ (i < alloc.vec.Vec.len self.routes) := by scalar_tac
    have hDrop : self.routes.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop]
  | succ k ih =>
    intro acc i hn hle hbound
    rw [eventstream.subclass_links.SubclassLinks.belows_loop]
    have hIn : i < alloc.vec.Vec.len self.routes := by scalar_tac
    have hi : i.val < self.routes.val.length := by scalar_tac
    have hDrop : self.routes.val.drop i.val = self.routes.val[i.val] :: self.routes.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hi
    simp only [hIn, ↓reduceIte, alloc.vec.Vec.index_slice_index]
    step as ⟨rf, rt, hr⟩
    simp only [hEq, bind_ok]
    by_cases hc : rt = child
    · simp only [hc, decide_true, ↓reduceIte]
      step as ⟨acc1, hacc1⟩
      step as ⟨i1, hi1⟩
      apply WP.spec_mono (ih acc1 i1 (by scalar_tac) (by scalar_tac) (by simp [hacc1]; scalar_tac))
      intro out hout
      rw [hout, hacc1, hDrop, hi1]
      simp [← hr, hc]
    · simp only [hc, decide_false, Bool.false_eq_true, ↓reduceIte, bind_ok]
      step as ⟨i1, hi1⟩
      apply WP.spec_mono (ih acc i1 (by scalar_tac) (by scalar_tac) (by scalar_tac))
      intro out hout
      rw [hout, hDrop, hi1]
      simp [← hr, hc]

theorem aboves_loop_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (parent : K) :
    ∀ (n : Nat) (acc : alloc.vec.Vec (K × Bool)) (i : Usize), self.routes.length - i.val = n →
      i.val ≤ self.routes.length → acc.length + n < Usize.max →
      eventstream.subclass_links.SubclassLinks.aboves_loop copy inst self parent acc i ⦃ out =>
        out.val = acc.val ++ ((self.routes.val.drop i.val).filter (fun r => r.1 == parent)).map
          (fun r => (r.2, true)) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro acc i hn hle _
    rw [eventstream.subclass_links.SubclassLinks.aboves_loop]
    have hPast : ¬ (i < alloc.vec.Vec.len self.routes) := by scalar_tac
    have hDrop : self.routes.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop]
  | succ k ih =>
    intro acc i hn hle hbound
    rw [eventstream.subclass_links.SubclassLinks.aboves_loop]
    have hIn : i < alloc.vec.Vec.len self.routes := by scalar_tac
    have hi : i.val < self.routes.val.length := by scalar_tac
    have hDrop : self.routes.val.drop i.val = self.routes.val[i.val] :: self.routes.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hi
    simp only [hIn, ↓reduceIte, alloc.vec.Vec.index_slice_index]
    step as ⟨rf, rt, hr⟩
    simp only [hEq, bind_ok]
    by_cases hp : rf = parent
    · simp only [hp, decide_true, ↓reduceIte]
      step as ⟨acc1, hacc1⟩
      step as ⟨i1, hi1⟩
      apply WP.spec_mono (ih acc1 i1 (by scalar_tac) (by scalar_tac) (by simp [hacc1]; scalar_tac))
      intro out hout
      rw [hout, hacc1, hDrop, hi1]
      simp [← hr, hp]
    · simp only [hp, decide_false, Bool.false_eq_true, ↓reduceIte, bind_ok]
      step as ⟨i1, hi1⟩
      apply WP.spec_mono (ih acc i1 (by scalar_tac) (by scalar_tac) (by scalar_tac))
      intro out hout
      rw [hout, hDrop, hi1]
      simp [← hr, hp]

theorem add_from_loop_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (hNe : ∀ a b, inst.partialEqInst.ne a b = ok (!decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (f : K) (below : Bool) (abv : Slice (K × Bool)) :
    ∀ (n : Nat) (acc : alloc.vec.Vec (eventstream.subclass_route.SubclassRoute K)) (j : Usize),
      abv.length - j.val = n → j.val ≤ abv.length → acc.length + n < Usize.max →
      eventstream.subclass_links.SubclassLinks.add_from_loop copy inst self f below abv acc j ⦃ out =>
        out.val = acc.val ++ fromRoutes self.routes.val f below (abv.val.drop j.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro acc j hn hle _
    rw [eventstream.subclass_links.SubclassLinks.add_from_loop]
    have hPast : ¬ (j < Slice.len abv) := by scalar_tac
    have hDrop : abv.val.drop j.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop, fromRoutes]
  | succ k ih =>
    intro acc j hn hle hbound
    rw [eventstream.subclass_links.SubclassLinks.add_from_loop]
    have hIn : j < Slice.len abv := by scalar_tac
    have hj : j.val < abv.val.length := by scalar_tac
    have hDrop : abv.val.drop j.val = abv.val[j.val] :: abv.val.drop (j.val + 1) := List.drop_eq_getElem_cons hj
    simp only [hIn, ↓reduceIte]
    step as ⟨a, ha⟩
    obtain ⟨t, above⟩ := a
    simp only [uncurry_apply_pair, hNe, bind_ok]
    by_cases hft : f = t
    · subst hft
      simp only [decide_true, Bool.not_true, Bool.false_eq_true, ↓reduceIte, bind_ok]
      step as ⟨j1, hj1⟩
      apply WP.spec_mono (ih acc j1 (by scalar_tac) (by scalar_tac) (by scalar_tac))
      intro out hout
      rw [hout, hDrop, hj1]
      simp [fromRoutes, isNew, ← ha]
    · simp only [hft, decide_false, Bool.not_false, ↓reduceIte]
      step with has_route_refines copy inst hEq self f t as ⟨b, hb⟩
      by_cases hin : (f, t) ∈ self.routes.val
      · simp only [hb, hin, decide_true, ↓reduceIte, bind_ok]
        step as ⟨j1, hj1⟩
        apply WP.spec_mono (ih acc j1 (by scalar_tac) (by scalar_tac) (by scalar_tac))
        intro out hout
        rw [hout, hDrop, hj1]
        simp [fromRoutes, isNew, ← ha, hin]
      · simp only [hb, hin, decide_false, Bool.false_eq_true, ↓reduceIte,
          eventstream.subclass_route.SubclassRoute.new, bind_ok]
        step as ⟨acc1, hacc1⟩
        step as ⟨j1, hj1⟩
        apply WP.spec_mono (ih acc1 j1 (by scalar_tac) (by scalar_tac) (by simp [hacc1]; scalar_tac))
        intro out hout
        rw [hout, hacc1, hDrop, hj1]
        simp [fromRoutes, isNew, ← ha, hft, hin]

theorem fromRoutes_length_le (rs : List (Route K)) (f : K) (below : Bool) (abv : List (K × Bool)) :
    (fromRoutes rs f below abv).length ≤ abv.length := by
  simp only [fromRoutes, List.length_map]
  exact List.length_filter_le _ _

/-- The routes `declare_loop` adds from each of `bs` to the classes of `abv`. -/
def allRoutes (rs : List (Route K)) (bs abv : List (K × Bool)) : List (eventstream.subclass_route.SubclassRoute K) :=
  bs.flatMap fun b => fromRoutes rs b.1 b.2 abv

theorem allRoutes_length_le (rs : List (Route K)) (bs abv : List (K × Bool)) :
    (allRoutes rs bs abv).length ≤ bs.length * abv.length := by
  induction bs with
  | nil => simp [allRoutes]
  | cons b bs ih =>
    simp only [allRoutes, List.flatMap_cons, List.length_append, List.length_cons] at ih ⊢
    have h := fromRoutes_length_le rs b.1 b.2 abv
    rw [Nat.succ_mul]
    exact Nat.add_le_add (by simpa [Nat.add_comm] using h) ih |>.trans (by rw [Nat.add_comm])

theorem declare_loop_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (hNe : ∀ a b, inst.partialEqInst.ne a b = ok (!decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (bs abv : alloc.vec.Vec (K × Bool)) :
    ∀ (n : Nat) (acc : alloc.vec.Vec (eventstream.subclass_route.SubclassRoute K)) (i : Usize),
      bs.length - i.val = n → i.val ≤ bs.length → acc.length + n * abv.length < Usize.max →
      eventstream.subclass_links.SubclassLinks.declare_loop copy inst self acc bs abv i ⦃ out =>
        out.val = acc.val ++ allRoutes self.routes.val (bs.val.drop i.val) abv.val ⦄ := by
  intro n
  induction n with
  | zero =>
    intro acc i hn hle _
    rw [eventstream.subclass_links.SubclassLinks.declare_loop]
    have hPast : ¬ (i < alloc.vec.Vec.len bs) := by scalar_tac
    have hDrop : bs.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop, allRoutes]
  | succ k ih =>
    intro acc i hn hle hbound
    rw [eventstream.subclass_links.SubclassLinks.declare_loop]
    have hIn : i < alloc.vec.Vec.len bs := by scalar_tac
    have hi : i.val < bs.val.length := by scalar_tac
    have hDrop : bs.val.drop i.val = bs.val[i.val] :: bs.val.drop (i.val + 1) := List.drop_eq_getElem_cons hi
    simp only [hIn, ↓reduceIte, alloc.vec.Vec.index_slice_index]
    step as ⟨f, below, hb⟩
    simp only [eventstream.subclass_links.SubclassLinks.add_from]
    have hLen : acc.length + (alloc.vec.Vec.deref abv).length < Usize.max := by
      simp [alloc.vec.Vec.deref]
      have : abv.length ≤ (k + 1) * abv.length := Nat.le_mul_of_pos_left _ (Nat.succ_pos k)
      scalar_tac
    step with add_from_loop_refines copy inst hEq hNe self f below (alloc.vec.Vec.deref abv) _ acc 0#usize rfl
      (by simp) (by simpa using hLen) as ⟨acc1, hacc1⟩
    step as ⟨i1, hi1⟩
    have hAcc1 : acc1.length ≤ acc.length + abv.length := by
      have h := fromRoutes_length_le self.routes.val f below abv.val
      simp [hacc1, alloc.vec.Vec.deref] at h ⊢
      scalar_tac
    apply WP.spec_mono (ih acc1 i1 (by scalar_tac) (by scalar_tac) (by rw [Nat.succ_mul] at hbound; scalar_tac))
    intro out hout
    rw [hout, hacc1, hDrop, hi1]
    simp [allRoutes, ← hb, alloc.vec.Vec.deref]

omit [DecidableEq K] in
theorem record_loop_refines
    (added : Slice (eventstream.subclass_route.SubclassRoute K)) :
    ∀ (n : Nat) (s : eventstream.subclass_links.SubclassLinks K) (k : Usize),
      added.length - k.val = n → k.val ≤ added.length → s.routes.length + n < Usize.max →
      eventstream.subclass_links.SubclassLinks.record_loop copy s added k ⦃ out =>
        out.routes.val = s.routes.val ++ (added.val.drop k.val).map endpoints ⦄ := by
  intro n
  induction n with
  | zero =>
    intro s k hn hle _
    rw [eventstream.subclass_links.SubclassLinks.record_loop]
    have hPast : ¬ (k < Slice.len added) := by scalar_tac
    have hDrop : added.val.drop k.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hPast, hDrop]
  | succ m ih =>
    intro s k hn hle hbound
    rw [eventstream.subclass_links.SubclassLinks.record_loop]
    have hIn : k < Slice.len added := by scalar_tac
    have hk : k.val < added.val.length := by scalar_tac
    have hDrop : added.val.drop k.val = added.val[k.val] :: added.val.drop (k.val + 1) :=
      List.drop_eq_getElem_cons hk
    simp only [hIn, ↓reduceIte, eventstream.subclass_route.SubclassRoute.impl.from,
      eventstream.subclass_route.SubclassRoute.impl.to]
    step as ⟨r, hr⟩
    step as ⟨v, hv⟩
    step as ⟨k1, hk1⟩
    apply WP.spec_mono (ih { routes := v } k1 (by scalar_tac) (by scalar_tac) (by simp [hv]; scalar_tac))
    intro out hout
    rw [hout, hv, hDrop, hk1]
    simp [← hr, endpoints]

/-- `added` lists the routes of the loops, abv the model's routes. -/
theorem added_eq_allRoutes (rs : List (Route K)) (c p : K) (hcp : c ≠ p) :
    Spec.added rs c p = (allRoutes rs (Spec.belows rs c) (Spec.aboves rs p)).map toAdded := by
  unfold Spec.added allRoutes fromRoutes
  simp [hcp, List.filter_flatMap, List.map_flatMap, List.filter_map, List.map_map, toAdded, Function.comp_def]
  rfl

theorem belows_length (rs : List (Route K)) (c : K) : (Spec.belows rs c).length ≤ rs.length + 1 := by
  simp only [Spec.belows, List.length_cons, List.length_map]
  exact Nat.succ_le_succ (List.length_filter_le _ _)

theorem aboves_length (rs : List (Route K)) (p : K) : (Spec.aboves rs p).length ≤ rs.length + 1 := by
  simp only [Spec.aboves, List.length_cons, List.length_map]
  exact Nat.succ_le_succ (List.length_filter_le _ _)

/-- The extracted `declare` returns the model's added routes and leaves the model's routes. -/
theorem declare_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (hNe : ∀ a b, inst.partialEqInst.ne a b = ok (!decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (c p : K)
    (hbound : self.routes.length + (self.routes.length + 1) * (self.routes.length + 1) < Usize.max) :
    eventstream.subclass_links.SubclassLinks.declare copy inst self c p ⦃ r =>
      r.1.val.map toAdded = Spec.added self.routes.val c p ∧
        r.2.routes.val = Spec.declare self.routes.val c p ⦄ := by
  unfold eventstream.subclass_links.SubclassLinks.declare
  simp only [hEq, bind_ok]
  by_cases hcp : c = p
  · simp [hcp, Spec.added, Spec.declare]
  simp only [hcp, decide_false, Bool.false_eq_true, ↓reduceIte]
  have hb := belows_length self.routes.val c
  have ha := aboves_length self.routes.val p
  have hsq : self.routes.length + 1 ≤ (self.routes.length + 1) * (self.routes.length + 1) :=
    Nat.le_mul_self _
  unfold eventstream.subclass_links.SubclassLinks.belows
  step as ⟨b0, hb0⟩
  step with belows_loop_refines copy inst hEq self c _ b0 0#usize rfl (by simp) (by simp [hb0]; scalar_tac)
    as ⟨bs, hbs⟩
  unfold eventstream.subclass_links.SubclassLinks.aboves
  step as ⟨a0, ha0⟩
  step with aboves_loop_refines copy inst hEq self p _ a0 0#usize rfl (by simp) (by simp [ha0]; scalar_tac)
    as ⟨abv, has⟩
  have hbsSpec : bs.val = Spec.belows self.routes.val c := by simp [hbs, hb0, Spec.belows]
  have hasSpec : abv.val = Spec.aboves self.routes.val p := by simp [has, ha0, Spec.aboves]
  have hProd : bs.length * abv.length ≤ (self.routes.length + 1) * (self.routes.length + 1) := by
    have h1 : bs.length ≤ self.routes.length + 1 := by simpa [hbsSpec] using hb
    have h2 : abv.length ≤ self.routes.length + 1 := by simpa [hasSpec] using ha
    exact Nat.mul_le_mul h1 h2
  step with declare_loop_refines copy inst hEq hNe self bs abv _ (alloc.vec.Vec.new _) 0#usize rfl (by simp)
    (by simp; scalar_tac) as ⟨added, hadded⟩
  have hAddedLen : added.length ≤ (self.routes.length + 1) * (self.routes.length + 1) := by
    have h := allRoutes_length_le self.routes.val bs.val abv.val
    simp [hadded] at h ⊢
    scalar_tac
  unfold eventstream.subclass_links.SubclassLinks.record
  step with record_loop_refines copy (alloc.vec.Vec.deref added) _ self 0#usize rfl (by simp)
    (by simp [alloc.vec.Vec.deref]; scalar_tac) as ⟨self1, hself1⟩
  have hAdded : added.val.map toAdded = Spec.added self.routes.val c p := by
    rw [added_eq_allRoutes _ _ _ hcp, ← hbsSpec, ← hasSpec, hadded]
    simp
  refine ⟨hAdded, ?_⟩
  rw [hself1]
  unfold Spec.declare
  rw [← hAdded]
  simp [alloc.vec.Vec.deref, endpoints, toAdded, Function.comp_def]

/-- The extracted `reaches` answers whether the classes are equal or a route joins them. -/
theorem reaches_refines (hEq : ∀ a b, inst.partialEqInst.eq a b = ok (decide (a = b)))
    (self : eventstream.subclass_links.SubclassLinks K) (f t : K) :
    eventstream.subclass_links.SubclassLinks.reaches copy inst self f t ⦃ b =>
      b = decide (f = t ∨ (f, t) ∈ self.routes.val) ⦄ := by
  unfold eventstream.subclass_links.SubclassLinks.reaches
  simp only [hEq, bind_ok]
  by_cases h : f = t
  · simp [h]
  · simp only [h, decide_false, Bool.false_eq_true, ↓reduceIte]
    apply WP.spec_mono (has_route_refines copy inst hEq self f t)
    intro b hb
    simp [hb]

end Refinement

end EventSubclassLinks.Proofs
