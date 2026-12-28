/- What the operations of `JoinMap` do to the map that `Spec.lookup` reads from its entries.
`VersionVector` and `PruningInitialized` both store such a map. -/
import DistributedDataDomain.Funs
import DistributedDataDomain.Spec

namespace DistributedDataDomain.JoinMap

open Aeneas Aeneas.Std Result fraktor_distributed_data_kernel_domain DistributedDataDomain.Spec
open join_map

variable {K V : Type _} [LinearOrder K]

/- Lists -/

theorem lookup_skip (pre rest : List (K × V)) (k : K) (other : ∀ e ∈ pre, e.1 ≠ k) :
    lookup (pre ++ rest) k = lookup rest k := by
  induction pre with
  | nil => rfl
  | cons e pre ih =>
    simp only [List.mem_cons, forall_eq_or_imp] at other
    simp only [List.cons_append, lookup, ih other.2, ite_eq_right (Ne.symm other.1)]

theorem lookup_missing (l : List (K × V)) (k : K) : lookup l k = ⊥ ↔ ∀ e ∈ l, e.1 ≠ k := by
  induction l with
  | nil => simp [lookup]
  | cons e l ih =>
    by_cases same : k = e.1
    · simp [lookup, same]
    · simp [lookup, same, ih, Ne.symm same]

theorem lookup_mid (pre rest : List (K × V)) (key k : K) (value : V) (other : ∀ e ∈ pre, e.1 ≠ key) :
    lookup (pre ++ (key, value) :: rest) k =
      if k = key then (value : WithBot V) else lookup (pre ++ rest) k := by
  induction pre with
  | nil => simp [lookup]
  | cons e pre ih =>
    simp only [List.mem_cons, forall_eq_or_imp] at other
    simp only [List.cons_append, lookup, ih other.2]
    by_cases same : k = key
    · simp [same, Ne.symm other.1]
    · simp [same]

theorem sorted_mid (pre rest : List (K × V)) (key : K) (value : V) :
    Sorted (pre ++ (key, value) :: rest) ↔
      Sorted (pre ++ rest) ∧ (∀ e ∈ pre, e.1 < key) ∧ ∀ e ∈ rest, key < e.1 := by
  simp only [Sorted, List.pairwise_append, List.pairwise_cons, List.mem_cons, forall_eq_or_imp]
  constructor
  · rintro ⟨h1, ⟨h2, h3⟩, h4⟩
    exact ⟨⟨h1, h3, fun a ha => (h4 a ha).2⟩, fun a ha => (h4 a ha).1, h2⟩
  · rintro ⟨⟨h1, h3, h4⟩, h5, h2⟩
    exact ⟨h1, ⟨h2, h3⟩, fun a ha => ⟨h5 a ha, h4 a ha⟩⟩

/- Two sorted lists with the same map are the same list. -/
theorem sorted_ext (a b : List (K × V)) (sa : Sorted a) (sb : Sorted b)
    (same : ∀ k, lookup a k = lookup b k) : a = b := by
  induction a generalizing b with
  | nil =>
    cases b with
    | nil => rfl
    | cons e b => have := same e.1; simp [lookup] at this
  | cons e a ih =>
    cases b with
    | nil => have := same e.1; simp [lookup] at this
    | cons f b =>
      have ha := List.pairwise_cons.1 sa
      have hb := List.pairwise_cons.1 sb
      have na : ∀ k, k ≤ e.1 → lookup a k = ⊥ := fun k hk =>
        (lookup_missing a k).2 fun x hx => ne_of_gt (lt_of_le_of_lt hk (ha.1 x hx))
      have nb : ∀ k, k ≤ f.1 → lookup b k = ⊥ := fun k hk =>
        (lookup_missing b k).2 fun x hx => ne_of_gt (lt_of_le_of_lt hk (hb.1 x hx))
      have keys : e.1 = f.1 := by
        rcases lt_trichotomy e.1 f.1 with h | h | h
        · have := same e.1; simp [lookup, ne_of_lt h, nb _ (le_of_lt h)] at this
        · exact h
        · have := same f.1; simp [lookup, ne_of_lt h, na _ (le_of_lt h)] at this
      have values : e.2 = f.2 := by
        have := same e.1; simpa [lookup, keys] using this
      have tails : a = b := by
        apply ih b ha.2 hb.2
        intro k
        by_cases h : k = e.1
        · rw [na k (le_of_eq h), nb k (le_of_eq (h.trans keys))]
        · have := same k
          simpa [lookup, h, show ¬ k = f.1 from fun x => h (x.trans keys.symm)] using this
      rw [Prod.ext keys values, tails]

theorem joinMap_ext (a b : JoinMap K V) (sa : Sorted a.entries.val) (sb : Sorted b.entries.val)
    (same : ∀ k, lookup a.entries.val k = lookup b.entries.val k) : a = b := by
  have := alloc.vec.Vec.ext _ _ (sorted_ext _ _ sa sb same)
  cases a; cases b; simp_all

/- Results of the library operations -/

theorem ok_of_spec {α : Type _} {m : Result α} {p : α → Prop} (h : WP.spec m p) :
    ∃ x, m = ok x ∧ p x := by
  cases m with
  | ret x => exact ⟨x, rfl, by simpa using h⟩
  | div => simp at h
  | vis e k => simp at h

theorem add_one (x : Usize) (room : x.val < Usize.max) : ∃ y : Usize, x + 1#usize = ok y ∧ y.val = x.val + 1 :=
  ok_of_spec (by simpa using UScalar.add_spec (x := x) (y := 1#usize) (by scalar_tac))

theorem index_ok {α : Type _} (v : alloc.vec.Vec α) (i : Usize) (h : i.val < v.val.length) :
    alloc.vec.Vec.index (core.slice.index.SliceIndexUsizeSlice α) v i = ok v.val[i.val] := by
  obtain ⟨x, hx, rfl⟩ := ok_of_spec (alloc.vec.Vec.index_usize_spec v i h)
  rw [alloc.vec.Vec.index_slice_index, hx]

theorem index_mut_ok {α : Type _} (v : alloc.vec.Vec α) (i : Usize) (h : i.val < v.val.length) :
    alloc.vec.Vec.index_mut (core.slice.index.SliceIndexUsizeSlice α) v i =
      ok (v.val[i.val], v.set i) := by
  rw [alloc.vec.Vec.index_mut_slice_index, alloc.vec.Vec.index_mut_usize,
    ← alloc.vec.Vec.index_slice_index, index_ok v i h]
  simp

/- `find` -/

/- What `find` says about a sorted list: its place splits the lower keys from the others. -/
structure Found (l : List (K × V)) (key : K) (place : Nat) (found : Bool) (pre rest : List (K × V)) :
    Prop where
  split : l = pre ++ rest
  length : pre.length = place
  lower : ∀ e ∈ pre, e.1 < key
  here : found = true → ∃ value tail, rest = (key, value) :: tail
  notHere : found = false → ∀ e ∈ rest, key < e.1


private theorem found_at (l : List (K × V)) (key : K) (i : Nat) (found : Bool)
    (bound : i ≤ l.length) (lower : ∀ j, (h : j < l.length) → j < i → l[j].1 < key)
    (here : found = true → ∃ h : i < l.length, l[i].1 = key)
    (upper : found = false → ∀ j, (h : j < l.length) → i ≤ j → key < l[j].1) :
    ∃ pre rest, Found l key i found pre rest := by
  refine ⟨l.take i, l.drop i, (List.take_append_drop i l).symm, by simp [bound], ?_, ?_, ?_⟩
  · intro e he
    obtain ⟨j, hj, rfl⟩ := List.mem_iff_getElem.1 he
    simp only [List.length_take, lt_min_iff] at hj
    simpa using lower j hj.2 hj.1
  · intro hf
    obtain ⟨h, hk⟩ := here hf
    refine ⟨l[i].2, l.drop (i + 1), ?_⟩
    rw [List.drop_eq_getElem_cons h, ← hk]
  · intro hf e he
    obtain ⟨j, hj, rfl⟩ := List.mem_iff_getElem.1 he
    simp only [List.length_drop] at hj
    simpa using upper hf (i + j) (by grind) (by grind)

theorem find_loop_ok (ord : core.cmp.Ord K) (lawful : LawfulOrd ord) (v : alloc.vec.Vec (K × V))
    (sorted : Sorted v.val) (key : K) (n : Nat) : ∀ low high : Usize, high.val - low.val ≤ n →
    low.val ≤ high.val → high.val ≤ v.val.length →
    (∀ j, (h : j < v.val.length) → j < low.val → v.val[j].1 < key) →
    (∀ j, (h : j < v.val.length) → high.val ≤ j → key < v.val[j].1) →
    ∃ place found pre rest, JoinMap.find_loop ord v key low high = ok (place, found) ∧
      Found v.val key place.val found pre rest := by
  have mono : ∀ i j, (hi : i < v.val.length) → (hj : j < v.val.length) → i < j →
      v.val[i].1 < v.val[j].1 := List.pairwise_iff_getElem.1 sorted
  induction n with
  | zero =>
    intro low high size order bound lower upper
    have stop : ¬ low < high := by scalar_tac
    obtain ⟨pre, rest, h⟩ := found_at v.val key low.val false (by scalar_tac) lower (by simp)
      (fun _ j h hj => upper j h (by scalar_tac))
    exact ⟨low, false, pre, rest, by rw [JoinMap.find_loop, ite_eq_right stop], h⟩
  | succ n ih =>
    intro low high size order bound lower upper
    by_cases go : low < high
    · obtain ⟨d, hd, dv, -⟩ := ok_of_spec (UScalar.sub_spec (x := high) (y := low) (by scalar_tac))
      obtain ⟨q, hq, qv⟩ := UScalar.div_spec d (y := 2#usize) (by simp)
      have qv' : q.val = d.val / 2 := by simpa using qv
      obtain ⟨middle, hm, mv⟩ := ok_of_spec (UScalar.add_spec (x := low) (y := q) (by scalar_tac))
      have inside : middle.val < v.val.length := by scalar_tac
      rw [JoinMap.find_loop, ite_eq_left go]
      simp only [hd, hq, hm, bind_ok, index_ok v middle inside, lawful.cmp]
      change ∃ place found pre rest, (match compare v.val[middle.val].1 key with
        | .lt => do
          let low1 ← middle + 1#usize
          JoinMap.find_loop ord v key low1 high
        | .eq => ok (middle, true)
        | .gt => JoinMap.find_loop ord v key low middle) = ok (place, found) ∧ _
      rcases lt_trichotomy v.val[middle.val].1 key with h | h | h
      · obtain ⟨next, hn, nv⟩ := add_one middle (by scalar_tac)
        simp only [compare_lt_iff_lt.2 h, hn, bind_ok]
        refine ih next high (by scalar_tac) (by scalar_tac) bound ?_ upper
        intro j hj hlt
        rcases Nat.lt_or_ge j middle.val with h' | h'
        · exact lt_trans (mono j middle.val hj inside h') h
        · have : j = middle.val := by scalar_tac
          subst this; exact h
      · simp only [compare_eq_iff_eq.2 h]
        obtain ⟨pre, rest, hf⟩ := found_at v.val key middle.val true (by scalar_tac)
          (fun j hj hlt => h ▸ mono j middle.val hj inside hlt) (fun _ => ⟨inside, h⟩) (by simp)
        exact ⟨middle, true, pre, rest, rfl, hf⟩
      · simp only [compare_gt_iff_gt.2 h]
        refine ih low middle (by scalar_tac) (by scalar_tac) (by scalar_tac) lower ?_
        intro j hj hge
        rcases Nat.lt_or_ge middle.val j with h' | h'
        · exact lt_trans h (mono middle.val j inside hj h')
        · have : j = middle.val := by scalar_tac
          subst this; exact h
    · obtain ⟨pre, rest, h⟩ := found_at v.val key low.val false (by scalar_tac) lower (by simp)
        (fun _ j h hj => upper j h (by scalar_tac))
      exact ⟨low, false, pre, rest, by rw [JoinMap.find_loop, ite_eq_right go], h⟩

variable [LinearOrder V] (ordK : core.cmp.Ord K) (cloneK : core.clone.Clone K) (ordV : core.cmp.Ord V)
  (copyV : core.marker.Copy V)

omit [LinearOrder V] in
theorem find_ok (lawful : LawfulOrd ordK) (m : JoinMap K V) (sorted : Sorted m.entries.val) (key : K)
    (from_ : Usize) (start : from_.val ≤ m.entries.val.length)
    (lower : ∀ e ∈ m.entries.val.take from_.val, e.1 < key) :
    ∃ place found pre rest, JoinMap.find ordK cloneK ordV copyV m key from_ = ok (place, found) ∧
      Found m.entries.val key place.val found pre rest := by
  refine find_loop_ok ordK lawful m.entries sorted key _ from_ (alloc.vec.Vec.len m.entries) le_rfl
    (by simpa using start) (by simp) ?_ ?_
  · intro j hj hlt
    exact lower _ (List.mem_iff_getElem.2 ⟨j, by simp [hj, hlt], by simp⟩)
  · intro j hj hge
    simp at hge
    exact absurd hj (by grind)

omit [LinearOrder V] in
theorem Found.lookup_eq {l : List (K × V)} {key : K} {place : Nat} {found : Bool}
    {pre rest : List (K × V)} (h : Found l key place found pre rest) :
    lookup l key = lookup rest key := by
  rw [h.split, lookup_skip _ _ _ fun e he => ne_of_lt (h.lower e he)]

omit [LinearOrder V] in
theorem Found.absent {l : List (K × V)} {key : K} {place : Nat}
    {pre rest : List (K × V)} (h : Found l key place false pre rest) : lookup l key = ⊥ := by
  rw [h.lookup_eq, lookup_missing]
  exact fun e he => ne_of_gt (h.notHere rfl e he)

/- The operations -/

omit [LinearOrder V] in
theorem get_ok (lawful : LawfulOrd ordK) (m : JoinMap K V) (sorted : Sorted m.entries.val) (key : K) :
    ∃ answer, JoinMap.get ordK cloneK ordV copyV m key = ok answer ∧
      Spec.read answer = lookup m.entries.val key := by
  obtain ⟨place, found, pre, rest, hfind, h⟩ :=
    find_ok ordK cloneK ordV copyV lawful m sorted key 0#usize (by simp) (by simp)
  cases found with
  | false => exact ⟨none, by simp [JoinMap.get, hfind], h.absent.symm⟩
  | true =>
    obtain ⟨value, tail, rfl⟩ := h.here rfl
    have inside : place.val < m.entries.val.length := by
      have := h.length; rw [h.split]; simp; scalar_tac
    have entry : m.entries.val[place.val] = (key, value) := by
      have := h.length; simp [h.split, ← this]
    exact ⟨some value, by simp [JoinMap.get, hfind, index_ok _ _ inside, entry,
      -alloc.vec.Vec.index_slice_index],
      by simp [h.lookup_eq, lookup, Spec.read]⟩

omit [LinearOrder K] [LinearOrder V] in
private theorem insertIdx_mid (pre rest : List (K × V)) (e : K × V) :
    (pre ++ rest).insertIdx pre.length e = pre ++ e :: rest := by
  induction pre with
  | nil => simp
  | cons x pre ih => simp [ih]

omit [LinearOrder K] [LinearOrder V] in
theorem insert_outcome (m : JoinMap K V) (pre rest : List (K × V)) (place : Usize)
    (split : m.entries.val = pre ++ rest) (length : pre.length = place.val) (key : K) (value : V) :
    (m.entries.val.length < Usize.max ∧ ∃ m', JoinMap.insert ordK cloneK ordV copyV m place key value = ok m' ∧
        m'.entries.val = pre ++ (key, value) :: rest) ∨
      (m.entries.val.length = Usize.max ∧
        ∃ e, JoinMap.insert ordK cloneK ordV copyV m place key value = fail e) := by
  have bound := m.entries.property
  have total : m.entries.val.length = pre.length + rest.length := by simp [split]
  by_cases room : m.entries.val.length < Usize.max
  · left
    refine ⟨room, ?_⟩
    by_cases inside : place < alloc.vec.Vec.len m.entries
    · obtain ⟨v, hv, vv⟩ := ok_of_spec (alloc.vec.Vec.insert_spec m.entries place (key, value)
        (by scalar_tac) (by scalar_tac))
      refine ⟨⟨v⟩, by simp only [JoinMap.insert, ite_eq_left inside, hv, bind_ok], ?_⟩
      simp [vv, split, ← length, insertIdx_mid]
    · obtain ⟨v, hv, vv⟩ := ok_of_spec (alloc.vec.Vec.push_spec m.entries (key, value) room)
      have nil : rest = [] := List.eq_nil_of_length_eq_zero (by scalar_tac)
      refine ⟨⟨v⟩, by simp only [JoinMap.insert, ite_eq_right inside, hv, bind_ok], ?_⟩
      simp [vv, split, nil]
  · right
    refine ⟨by scalar_tac, ?_⟩
    by_cases inside : place < alloc.vec.Vec.len m.entries
    · refine ⟨.maximumSizeExceeded, ?_⟩
      have : place.val < m.entries.length := by scalar_tac
      simp only [JoinMap.insert, ite_eq_left inside, alloc.vec.Vec.insert, ite_eq_left this]
      rw [dite_eq_right (by simpa using room)]
      simp
    · refine ⟨.maximumSizeExceeded, ?_⟩
      simp only [JoinMap.insert, ite_eq_right inside, alloc.vec.Vec.push]
      rw [dite_eq_right (by simp; scalar_tac)]
      simp

/- The entries after a write at the place that `find` gave. -/
omit [LinearOrder V] in
private theorem written (m : List (K × V)) (sorted : Sorted m) (key : K) (place : Nat) (found : Bool)
    (pre rest tail : List (K × V)) (h : Found m key place found pre rest)
    (cut : if found then ∃ old, rest = (key, old) :: tail else rest = tail) (value : V) :
    Sorted (pre ++ (key, value) :: tail) ∧
      ∀ k, lookup (pre ++ (key, value) :: tail) k =
        if k = key then (value : WithBot V) else lookup m k := by
  have other : ∀ e ∈ pre, e.1 ≠ key := fun e he => ne_of_lt (h.lower e he)
  cases found with
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte] at cut
    subst cut
    exact ⟨(sorted_mid ..).2 ⟨h.split ▸ sorted, h.lower, h.notHere rfl⟩,
      fun k => by rw [lookup_mid _ _ _ _ _ other, h.split]⟩
  | true =>
    simp only [↓reduceIte] at cut
    obtain ⟨old, rfl⟩ := cut
    have s := (sorted_mid pre tail key old).1 (h.split ▸ sorted)
    refine ⟨(sorted_mid ..).2 s, fun k => ?_⟩
    rw [lookup_mid _ _ _ _ _ other, h.split, lookup_mid _ _ _ _ _ other]
    by_cases same : k = key <;> simp [same]

omit [LinearOrder V] in
private theorem entry_at {m : List (K × V)} {key : K} {value : V} {place : Nat} {found : Bool}
    {pre tail : List (K × V)} (h : Found m key place found pre ((key, value) :: tail)) :
    ∃ inside : place < m.length, m[place] = (key, value) := by
  have length := h.length
  have inside : place < m.length := by rw [h.split]; simp; scalar_tac
  exact ⟨inside, by simp [h.split, ← length]⟩

omit [LinearOrder V] in
private theorem set_at {m : alloc.vec.Vec (K × V)} {key : K} {old : V} {place : Usize} {found : Bool}
    {pre tail : List (K × V)} (h : Found m.val key place.val found pre ((key, old) :: tail)) (value : V) :
    (m.set place (key, value)).val = pre ++ (key, value) :: tail := by
  simp [h.split, ← h.length]

omit [LinearOrder V] in
theorem put_outcome (lawful : LawfulOrd ordK) (m : JoinMap K V) (sorted : Sorted m.entries.val) (key : K)
    (value : V) :
    (∃ previous m', JoinMap.put ordK cloneK ordV copyV m key value = ok (previous, m') ∧
        Spec.read previous = lookup m.entries.val key ∧ Sorted m'.entries.val ∧
        ∀ k, lookup m'.entries.val k = if k = key then (value : WithBot V) else lookup m.entries.val k) ∨
      (lookup m.entries.val key = ⊥ ∧ m.entries.val.length = Usize.max ∧
        ∃ e, JoinMap.put ordK cloneK ordV copyV m key value = fail e) := by
  obtain ⟨place, found, pre, rest, hfind, h⟩ :=
    find_ok ordK cloneK ordV copyV lawful m sorted key 0#usize (by simp) (by simp)
  cases found with
  | false =>
    rcases insert_outcome ordK cloneK ordV copyV m pre rest place h.split h.length key value with
      ⟨-, m', hm, vm⟩ | ⟨full, e, he⟩
    · refine .inl ⟨none, m', by simp [JoinMap.put, hfind, hm], h.absent.symm, ?_⟩
      rw [vm]
      exact written _ sorted key _ _ pre rest rest h rfl value
    · exact .inr ⟨h.absent, full, e, by simp [JoinMap.put, hfind, he]⟩
  | true =>
    obtain ⟨old, tail, rfl⟩ := h.here rfl
    obtain ⟨inside, entry⟩ := entry_at h
    refine .inl ⟨some old, ⟨m.entries.set place (key, value)⟩, ?_, ?_, ?_⟩
    · simp [JoinMap.put, hfind, index_ok _ _ inside, index_mut_ok _ _ inside, entry,
      -alloc.vec.Vec.index_slice_index, -alloc.vec.Vec.index_mut_slice_index]
    · simp [h.lookup_eq, lookup, Spec.read]
    · rw [set_at h]
      exact written _ sorted key _ _ pre _ tail h ⟨old, rfl⟩ value

omit [LinearOrder V] in
theorem remove_ok (lawful : LawfulOrd ordK) (m : JoinMap K V) (sorted : Sorted m.entries.val) (key : K) :
    ∃ found m', JoinMap.remove ordK cloneK ordV copyV m key = ok (found, m') ∧
      (found = true ↔ lookup m.entries.val key ≠ ⊥) ∧ Sorted m'.entries.val ∧
      ∀ k, lookup m'.entries.val k = if k = key then ⊥ else lookup m.entries.val k := by
  obtain ⟨place, found, pre, rest, hfind, h⟩ :=
    find_ok ordK cloneK ordV copyV lawful m sorted key 0#usize (by simp) (by simp)
  cases found with
  | false =>
    refine ⟨false, m, by simp [JoinMap.remove, hfind], by simp [h.absent], sorted, fun k => ?_⟩
    by_cases same : k = key
    · simp [same, h.absent]
    · simp [same]
  | true =>
    obtain ⟨old, tail, rfl⟩ := h.here rfl
    obtain ⟨inside, entry⟩ := entry_at h
    have s := (sorted_mid pre tail key old).1 (h.split ▸ sorted)
    have erased : m.entries.val.eraseIdx place.val = pre ++ tail := by
      rw [h.split, ← h.length, List.eraseIdx_append_of_length_le le_rfl]; simp
    refine ⟨true, ⟨.from (m.entries.val.eraseIdx place.val)
      (Nat.le_trans (List.length_eraseIdx_le _ _) m.entries.property)⟩, ?_, ?_, ?_, ?_⟩
    · simp [JoinMap.remove, hfind, alloc.vec.Vec.remove, inside]
    · simp [h.lookup_eq, lookup]
    · simpa [erased] using s.1
    · intro k
      have other : ∀ e ∈ pre, e.1 ≠ key := fun e he => ne_of_lt (h.lower e he)
      have gone : lookup (pre ++ tail) key = ⊥ := by
        rw [lookup_skip _ _ _ other, lookup_missing]
        exact fun e he => ne_of_gt (s.2.2 e he)
      rw [alloc.vec.Vec.from_val, erased, h.split, lookup_mid _ _ _ _ _ other]
      by_cases same : k = key <;> simp [same, gone]

theorem raise_ok (lawfulV : LawfulOrd ordV) (m : JoinMap K V) (key : K) (old value : V) (place : Usize)
    (pre tail : List (K × V))
    (h : Found m.entries.val key place.val true pre ((key, old) :: tail)) :
    ∃ m', JoinMap.raise ordK cloneK ordV copyV m place value = ok (decide (old < value), m') ∧
      m'.entries.val = pre ++ (key, max old value) :: tail := by
  obtain ⟨inside, entry⟩ := entry_at h
  rcases lt_trichotomy old value with less | same | more
  · refine ⟨⟨m.entries.set place (key, value)⟩, ?_, by rw [set_at h, max_eq_right (le_of_lt less)]⟩
    simp [JoinMap.raise, index_ok _ _ inside, index_mut_ok _ _ inside, entry,
      -alloc.vec.Vec.index_slice_index, -alloc.vec.Vec.index_mut_slice_index, lawfulV.cmp,
      compare_lt_iff_lt.2 less, less]
  · refine ⟨m, ?_, by simp [h.split, same]⟩
    simp [JoinMap.raise, index_ok _ _ inside, entry,
      -alloc.vec.Vec.index_slice_index, lawfulV.cmp, same]
  · refine ⟨m, ?_, by simp [h.split, le_of_lt more]⟩
    simp [JoinMap.raise, index_ok _ _ inside, entry,
      -alloc.vec.Vec.index_slice_index, lawfulV.cmp, compare_gt_iff_gt.2 more,
      le_of_lt more]

/- `forget_unknown` -/

/- An entry that `that` does not know, with a value that is not above the floor. -/
def unknown (that : List (K × V)) (floor : V) (e : K × V) : Bool :=
  decide (e.2 ≤ floor ∧ lookup that e.1 = ⊥)

theorem is_unknown_ok (lawfulK : LawfulOrd ordK) (lawfulV : LawfulOrd ordV) (m that : JoinMap K V)
    (sortedThat : Sorted that.entries.val) (floor : V) (place : Usize)
    (inside : place.val < m.entries.val.length) :
    JoinMap.is_unknown ordK cloneK ordV copyV m place that floor =
      ok (unknown that.entries.val floor m.entries.val[place.val]) := by
  obtain ⟨⟨key, value⟩, entry⟩ : ∃ e, m.entries.val[place.val] = e := ⟨_, rfl⟩
  obtain ⟨answer, hg, hr⟩ := get_ok ordK cloneK ordV copyV lawfulK that sortedThat key
  have absent : lookup that.entries.val key = ⊥ ↔ answer = none := by
    rw [← hr]; cases answer <;> simp [Spec.read]
  simp only [JoinMap.is_unknown, index_ok _ _ inside, entry, bind_ok, lawfulV.cmp, unknown, absent]
  rcases lt_trichotomy value floor with h | h | h
  · cases answer <;> simp [hg, compare_lt_iff_lt.2 h, le_of_lt h]
  · cases answer <;> simp [hg, h]
  · cases answer <;> simp [compare_gt_iff_gt.2 h, not_le_of_gt h]

theorem forget_loop_ok (lawfulK : LawfulOrd ordK) (lawfulV : LawfulOrd ordV) (that : JoinMap K V)
    (sortedThat : Sorted that.entries.val) (floor : V) (rest : List (K × V)) :
    ∀ (m : JoinMap K V) (done : List (K × V)) (index : Usize) (forgot : Bool),
    m.entries.val = done ++ rest → done.length = index.val →
    ∃ v, JoinMap.forget_unknown_loop ordK cloneK ordV copyV m that floor index forgot =
        ok (v, forgot || rest.any (unknown that.entries.val floor)) ∧
      v.val = done ++ rest.filter (fun e => !unknown that.entries.val floor e) := by
  induction rest with
  | nil =>
    intro m done index forgot split length
    have stop : ¬ index < alloc.vec.Vec.len m.entries := by
      have : m.entries.val.length = done.length := by simp [split]
      scalar_tac
    exact ⟨m.entries, by rw [JoinMap.forget_unknown_loop]; simp [stop], by simp [split]⟩
  | cons e rest ih =>
    intro m done index forgot split length
    have total : m.entries.val.length = done.length + (rest.length + 1) := by simp [split]
    have inside : index.val < m.entries.val.length := by scalar_tac
    have go : index < alloc.vec.Vec.len m.entries := by scalar_tac
    have entry : m.entries.val[index.val] = e := by simp [split, ← length]
    have test : JoinMap.is_unknown ordK cloneK ordV copyV m index that floor =
        ok (unknown that.entries.val floor e) :=
      (is_unknown_ok ordK cloneK ordV copyV lawfulK lawfulV m that sortedThat floor index inside).trans
        (congrArg (fun x => ok (unknown that.entries.val floor x)) entry)
    rw [JoinMap.forget_unknown_loop]
    simp only [ite_eq_left go, test, bind_ok]
    cases h : unknown that.entries.val floor e with
    | true =>
      have erased : m.entries.val.eraseIdx index.val = done ++ rest := by
        rw [split, ← length, List.eraseIdx_append_of_length_le le_rfl]; simp
      obtain ⟨v, hv, vv⟩ := ih ⟨.from (m.entries.val.eraseIdx index.val)
        (Nat.le_trans (List.length_eraseIdx_le _ _) m.entries.property)⟩ done index true
        (by simpa using erased) length
      refine ⟨v, ?_, by simp [vv, h]⟩
      simp only [↓reduceIte, alloc.vec.Vec.remove, List.getElem?_eq_getElem inside, bind_ok]
      exact hv.trans (by simp [h])
    | false =>
      obtain ⟨index1, hi, iv⟩ := add_one index (by have := m.entries.property; scalar_tac)
      obtain ⟨v, hv, vv⟩ := ih m (done ++ [e]) index1 forgot (by simp [split]) (by simp [iv, length])
      refine ⟨v, ?_, by simp [vv, h]⟩
      simp only [Bool.false_eq_true, ↓reduceIte, hi, bind_ok, hv]
      simp [h]

/- A sorted list after some entries are gone. -/
omit [LinearOrder V] in
private theorem lookup_filter (l : List (K × V)) (sorted : Sorted l) (keep : K × V → Bool) (k : K) :
    lookup (l.filter keep) k = ⊥ ∧ (∃ value : V, lookup l k = value ∧ keep (k, value) = false) ∨
      lookup (l.filter keep) k = lookup l k ∧ ∀ value : V, lookup l k = value → keep (k, value) = true := by
  induction l with
  | nil => right; simp [lookup]
  | cons e l ih =>
    obtain ⟨above, tail⟩ := List.pairwise_cons.1 sorted
    by_cases same : k = e.1
    · subst same
      cases h : keep e with
      | true => right; simp [h, lookup, WithBot.coe_inj]
      | false =>
        left
        refine ⟨?_, e.2, by simp [lookup], h⟩
        rw [List.filter_cons_of_neg (by simp [h]), lookup_missing]
        exact fun x hx => ne_of_gt (above x (List.mem_filter.1 hx).1)
    · cases h : keep e with
      | true => simpa [h, lookup, same] using ih tail
      | false => simpa [h, lookup, same] using ih tail

/- What `forget_unknown` leaves behind. -/
theorem forget_unknown_ok (lawfulK : LawfulOrd ordK) (lawfulV : LawfulOrd ordV) (m that : JoinMap K V)
    (sorted : Sorted m.entries.val) (sortedThat : Sorted that.entries.val) (floor : V) :
    ∃ forgot m', JoinMap.forget_unknown ordK cloneK ordV copyV m that floor = ok (forgot, m') ∧
      Sorted m'.entries.val ∧
      (∀ k, lookup m'.entries.val k =
        if lookup that.entries.val k = ⊥ ∧ lookup m.entries.val k ≤ (floor : WithBot V) then ⊥
        else lookup m.entries.val k) ∧
      (forgot = true ↔ ∃ k, lookup m.entries.val k ≠ ⊥ ∧ lookup that.entries.val k = ⊥ ∧
        lookup m.entries.val k ≤ (floor : WithBot V)) := by
  obtain ⟨v, hv, vv⟩ := forget_loop_ok ordK cloneK ordV copyV lawfulK lawfulV that sortedThat floor
    m.entries.val m [] 0#usize false rfl (by simp)
  have view : ∀ k, lookup v.val k =
      if lookup that.entries.val k = ⊥ ∧ lookup m.entries.val k ≤ (floor : WithBot V) then ⊥
      else lookup m.entries.val k := by
    intro k
    rw [vv, List.nil_append]
    rcases lookup_filter m.entries.val sorted (fun e => !unknown that.entries.val floor e) k with
      ⟨gone, value, hl, hk⟩ | ⟨same, hk⟩
    · simp only [unknown, Bool.not_eq_eq_eq_not, Bool.not_false, decide_eq_true_eq] at hk
      rw [gone, hl]; simp [hk.1, hk.2]
    · rw [same]
      cases hl : lookup m.entries.val k with
      | bot => simp
      | coe value =>
        have := hk value hl
        simp only [unknown, Bool.not_eq_eq_eq_not, Bool.not_true, decide_eq_false_iff_not] at this
        rw [ite_eq_right]
        intro h; exact this ⟨by simpa using h.2, h.1⟩
  refine ⟨m.entries.val.any (unknown that.entries.val floor), ⟨v⟩,
    by simp [JoinMap.forget_unknown, hv], ?_, view, ?_⟩
  · simp only [vv, List.nil_append]; exact List.Pairwise.filter _ sorted
  · simp only [List.any_eq_true]
    constructor
    · rintro ⟨e, he, hu⟩
      simp only [unknown, decide_eq_true_eq] at hu
      obtain ⟨pre, post, split⟩ := List.append_of_mem he
      have here : lookup m.entries.val e.1 = (e.2 : WithBot V) := by
        have s := (sorted_mid pre post e.1 e.2).1 (split ▸ sorted)
        rw [split, lookup_mid _ _ _ _ _ fun x hx => ne_of_lt (s.2.1 x hx)]; simp
      exact ⟨e.1, by simp [here], hu.2, by simpa [here] using hu.1⟩
    · rintro ⟨k, present, absent, low⟩
      by_contra none
      push Not at none
      have all : v.val = m.entries.val := by
        rw [vv, List.nil_append, List.filter_eq_self]
        exact fun e he => by simpa using none e he
      have := view k
      rw [all] at this
      simp [absent, low] at this
      exact present this

/- `merge` -/

/- What a merge leaves behind, where `rest` are the entries that it still has to take. -/
structure Merged (m rest : List (K × V)) (changed : Bool) (changed' : Bool) (m' : List (K × V)) : Prop where
  sorted : Sorted m'
  lookup : ∀ k, lookup m' k = max (lookup m k) (lookup rest k)
  changed : changed' = true ↔ changed = true ∨ ∃ k, Spec.lookup m k < Spec.lookup rest k
  length : m'.length = m.length + missing m rest

/- One entry of the other map, taken. -/
private theorem merged_step (m rest m1 : List (K × V)) (key : K) (value : V) (changed changed' : Bool)
    (m' : List (K × V)) (above : ∀ e ∈ rest, key < e.1)
    (view : ∀ k, lookup m1 k = if k = key then max (lookup m key) (value : WithBot V) else lookup m k)
    (length : m1.length = m.length + if lookup m key = ⊥ then 1 else 0)
    (h : Merged m1 rest (changed || decide (lookup m key < (value : WithBot V))) changed' m') :
    Merged m ((key, value) :: rest) changed changed' m' := by
  have gone : lookup rest key = ⊥ := (lookup_missing _ _).2 fun e he => ne_of_gt (above e he)
  refine ⟨h.sorted, fun k => ?_, ?_, ?_⟩
  · rw [h.lookup, view]
    by_cases same : k = key
    · simp [lookup, same, gone]
    · simp [lookup, same]
  · rw [h.changed, Bool.or_eq_true, decide_eq_true_iff, or_assoc]
    refine or_congr_right ⟨?_, ?_⟩
    · rintro (less | ⟨k, less⟩)
      · exact ⟨key, by simpa [lookup] using less⟩
      · have other : k ≠ key := by rintro rfl; simp [gone] at less
        exact ⟨k, by simpa [lookup, view, other] using less⟩
    · rintro ⟨k, less⟩
      by_cases same : k = key
      · exact .inl (by simpa [lookup, same] using less)
      · exact .inr ⟨k, by simpa [lookup, view, same] using less⟩
  · have others : missing m1 rest = missing m rest := by
      unfold missing
      congr 1
      refine List.filter_congr fun e he => ?_
      simp [view, ne_of_gt (above e he)]
    rw [h.length, length, others]
    by_cases absent : lookup m key = ⊥
    · simp [missing, absent]; ring
    · simp [missing, absent]

theorem merge_loop_outcome (lawfulK : LawfulOrd ordK) (lawfulC : LawfulClone cloneK)
    (lawfulV : LawfulOrd ordV) (that : JoinMap K V) (sortedThat : Sorted that.entries.val) (n : Nat) :
    ∀ (m : JoinMap K V) (from_ other : Usize) (changed : Bool), that.entries.val.length - other.val ≤ n →
    Sorted m.entries.val → from_.val ≤ m.entries.val.length → other.val ≤ that.entries.val.length →
    (∀ e ∈ m.entries.val.take from_.val, ∀ f ∈ that.entries.val.drop other.val, e.1 < f.1) →
    let rest := that.entries.val.drop other.val
    let run := JoinMap.merge_loop ordK cloneK ordV copyV m that from_ other changed
    (∃ changed' m', run = ok (changed', m') ∧
        Merged m.entries.val rest changed changed' m'.entries.val) ∨
      (Usize.max < m.entries.val.length + missing m.entries.val rest ∧ ∃ e, run = fail e) := by
  induction n with
  | zero =>
    intro m from_ other changed size sorted _ bound _
    have stop : ¬ other < alloc.vec.Vec.len that.entries := by scalar_tac
    have nil : that.entries.val.drop other.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp only [nil]
    exact .inl ⟨changed, m, by rw [JoinMap.merge_loop]; simp [stop],
      ⟨sorted, by simp [lookup], by simp [lookup], by simp [missing]⟩⟩
  | succ n ih =>
    intro m from_ other changed size sorted start bound lower
    by_cases go : other < alloc.vec.Vec.len that.entries
    · have inside : other.val < that.entries.val.length := by scalar_tac
      obtain ⟨⟨key, value⟩, entry⟩ : ∃ e, that.entries.val[other.val] = e := ⟨_, rfl⟩
      have cons : that.entries.val.drop other.val =
          (key, value) :: that.entries.val.drop (other.val + 1) := by
        rw [List.drop_eq_getElem_cons inside, entry]
      simp only [cons] at lower ⊢
      have above : ∀ e ∈ that.entries.val.drop (other.val + 1), key < e.1 := by
        have := List.Pairwise.sublist (List.drop_sublist other.val _) sortedThat
        rw [cons] at this
        exact (List.pairwise_cons.1 this).1
      obtain ⟨other1, ho, ov⟩ := add_one other (by scalar_tac)
      obtain ⟨place, found, pre, tail, hfind, h⟩ := find_ok ordK cloneK ordV copyV lawfulK m sorted key
        from_ start (fun e he => lower e he (key, value) (by simp))
      have run : JoinMap.merge_loop ordK cloneK ordV copyV m that from_ other changed =
          (do
            let (m1, differs) ←
              if found then do
                let (differs1, m2) ← JoinMap.raise ordK cloneK ordV copyV m place value
                ok (m2, differs1)
              else do
                let m2 ← JoinMap.insert ordK cloneK ordV copyV m place key value
                ok (m2, true)
            let from1 ← place + 1#usize
            JoinMap.merge_loop ordK cloneK ordV copyV m1 that from1 other1 (changed || differs)) := by
        rw [JoinMap.merge_loop]
        simp only [ite_eq_left go, index_ok _ _ inside, entry, bind_ok, lawfulC.clone, ho]
        cases changed <;> simp [hfind]
      rw [run]
      -- The rest of the walk, from the entries that both cases leave
      have next : ∀ (m1 : JoinMap K V) (now : V) (tail1 : List (K × V)),
          m1.entries.val = pre ++ (key, now) :: tail1 → Sorted m1.entries.val →
          (∀ k, lookup m1.entries.val k =
            if k = key then max (lookup m.entries.val key) (value : WithBot V)
            else lookup m.entries.val k) →
          (m1.entries.val.length = m.entries.val.length +
            if lookup m.entries.val key = ⊥ then 1 else 0) →
          (∃ changed' m', (do
              let from1 ← place + 1#usize
              JoinMap.merge_loop ordK cloneK ordV copyV m1 that from1 other1
                (changed || decide (lookup m.entries.val key < (value : WithBot V)))) = ok (changed', m') ∧
            Merged m.entries.val ((key, value) :: that.entries.val.drop (other.val + 1)) changed changed'
              m'.entries.val) ∨
          (Usize.max < m.entries.val.length +
              missing m.entries.val ((key, value) :: that.entries.val.drop (other.val + 1)) ∧
            ∃ e, (do
              let from1 ← place + 1#usize
              JoinMap.merge_loop ordK cloneK ordV copyV m1 that from1 other1
                (changed || decide (lookup m.entries.val key < (value : WithBot V)))) = fail e) := by
        intro m1 now tail1 split1 sorted1 view length1
        have size1 := m1.entries.property
        have pl := h.length
        have len1 : m1.entries.val.length = pre.length + (tail1.length + 1) := by simp [split1]
        obtain ⟨from1, hf, fv⟩ := add_one place (by scalar_tac)
        simp only [hf, bind_ok]
        have before : m1.entries.val.take from1.val = pre ++ [(key, now)] := by
          rw [split1, fv, ← pl, List.take_append]; simp
        have result := ih m1 from1 other1
          (changed || decide (lookup m.entries.val key < (value : WithBot V))) (by scalar_tac) sorted1
          (by scalar_tac) (by scalar_tac) (by
            intro e he f hf'
            rw [ov] at hf'
            rw [before] at he
            rcases List.mem_append.1 he with he | he
            · exact lt_trans (h.lower e he) (above f hf')
            · rw [List.mem_singleton.1 he]; exact above f hf')
        rw [ov] at result
        rcases result with ⟨changed', m', hr, merged⟩ | ⟨full, e, he⟩
        · exact .inl ⟨changed', m', hr, merged_step _ _ _ key value _ _ _ above view length1 merged⟩
        · refine .inr ⟨?_, e, he⟩
          have others : missing m1.entries.val (that.entries.val.drop (other.val + 1)) =
              missing m.entries.val (that.entries.val.drop (other.val + 1)) := by
            unfold missing
            congr 1
            refine List.filter_congr fun e he => ?_
            simp [view, ne_of_gt (above e he)]
          rw [others, length1] at full
          by_cases absent : lookup m.entries.val key = ⊥
          · simp [missing, absent] at full ⊢; scalar_tac
          · simp [missing, absent] at full ⊢; scalar_tac
      cases found with
      | false =>
        rcases insert_outcome ordK cloneK ordV copyV m pre tail place h.split h.length key value with
          ⟨-, m1, hm, vm⟩ | ⟨full, e, he⟩
        · obtain ⟨s1, view⟩ := written _ sorted key _ _ pre tail tail h rfl value
          rw [← vm] at s1 view
          have := next m1 value tail vm s1 (by simpa [h.absent] using view)
            (by rw [h.absent]; simp [vm, h.split]; ring)
          simpa [hm, h.absent] using this
        · refine .inr ⟨?_, e, by simp [he]⟩
          simp [missing, h.absent, full]
      | true =>
        obtain ⟨old, tail1, rfl⟩ := h.here rfl
        have present : lookup m.entries.val key = (old : WithBot V) := by simp [h.lookup_eq, lookup]
        obtain ⟨m1, hm, vm⟩ := raise_ok ordK cloneK ordV copyV lawfulV m key old value place pre tail1 h
        obtain ⟨s1, view⟩ := written _ sorted key _ _ pre _ tail1 h ⟨old, rfl⟩ (max old value)
        rw [← vm] at s1 view
        have := next m1 (max old value) tail1 vm s1 (by simpa [present] using view)
          (by rw [present]; simp [vm, h.split])
        simpa [hm, present] using this
    · have nil : that.entries.val.drop other.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
      simp only [nil]
      exact .inl ⟨changed, m, by rw [JoinMap.merge_loop]; simp [go],
        ⟨sorted, by simp [lookup], by simp [lookup], by simp [missing]⟩⟩

theorem merge_outcome (lawfulK : LawfulOrd ordK) (lawfulC : LawfulClone cloneK)
    (lawfulV : LawfulOrd ordV) (m that : JoinMap K V) (sorted : Sorted m.entries.val)
    (sortedThat : Sorted that.entries.val) :
    (∃ changed m', JoinMap.merge ordK cloneK ordV copyV m that = ok (changed, m') ∧
        Merged m.entries.val that.entries.val false changed m'.entries.val) ∨
      (Usize.max < m.entries.val.length + missing m.entries.val that.entries.val ∧
        ∃ e, JoinMap.merge ordK cloneK ordV copyV m that = fail e) := by
  simpa using merge_loop_outcome ordK cloneK ordV copyV lawfulK lawfulC lawfulV that sortedThat _ m
    0#usize 0#usize false le_rfl sorted (by simp) (by simp) (by simp)

/- `differences` -/

/- Whether some key has a lower value on the left, after one step of the walk. -/
private theorem lt_cons (a b : List (K × V)) (key : K) (value other : V)
    (above : ∀ e ∈ a, key < e.1) (above' : ∀ e ∈ b, key < e.1) :
    (∃ k, lookup ((key, value) :: a) k < lookup ((key, other) :: b) k) ↔
      value < other ∨ ∃ k, lookup a k < lookup b k := by
  have gone : lookup b key = ⊥ := (lookup_missing _ _).2 fun e he => ne_of_gt (above' e he)
  constructor
  · rintro ⟨k, less⟩
    by_cases same : k = key
    · exact .inl (by simpa [lookup, same] using less)
    · exact .inr ⟨k, by simpa [lookup, same] using less⟩
  · rintro (less | ⟨k, less⟩)
    · exact ⟨key, by simpa [lookup] using less⟩
    · have same : k ≠ key := by rintro rfl; simp [gone] at less
      exact ⟨k, by simpa [lookup, same] using less⟩

private theorem lt_only_left (a b : List (K × V)) (key : K) (value : V) (above' : ∀ e ∈ b, key < e.1) :
    ((∃ k, lookup ((key, value) :: a) k < lookup b k) ↔ ∃ k, lookup a k < lookup b k) ∧
      ∃ k, lookup b k < lookup ((key, value) :: a) k := by
  have gone : lookup b key = ⊥ := (lookup_missing _ _).2 fun e he => ne_of_gt (above' e he)
  have other : ∀ k x, x < lookup b k → k ≠ key := by rintro k x less rfl; simp [gone] at less
  refine ⟨exists_congr fun k => ⟨fun less => ?_, fun less => ?_⟩, key, by simp [gone, lookup]⟩
  · simpa [lookup, other k _ less] using less
  · simpa [lookup, other k _ less] using less

theorem differences_loop_ok (lawfulK : LawfulOrd ordK) (lawfulV : LawfulOrd ordV) (a b : JoinMap K V)
    (sortedA : Sorted a.entries.val) (sortedB : Sorted b.entries.val) (n : Nat) :
    ∀ (below above : Bool) (mine theirs : Usize),
    (a.entries.val.length - mine.val) + (b.entries.val.length - theirs.val) ≤ n →
    ∃ below' above' mine' theirs',
      JoinMap.differences_loop ordK ordV a b below above mine theirs =
        ok (a.entries, b, below', above', mine', theirs') ∧
      ((below' = true ∨ theirs'.val < b.entries.val.length) ↔ below = true ∨
        ∃ k, lookup (a.entries.val.drop mine.val) k < lookup (b.entries.val.drop theirs.val) k) ∧
      ((above' = true ∨ mine'.val < a.entries.val.length) ↔ above = true ∨
        ∃ k, lookup (b.entries.val.drop theirs.val) k < lookup (a.entries.val.drop mine.val) k) := by
  have some_lt : ∀ (l : List (K × V)) (i : Nat), (∃ k, ⊥ < lookup (l.drop i) k) ↔ i < l.length := by
    intro l i
    constructor
    · rintro ⟨k, less⟩
      by_contra h
      simp [List.drop_eq_nil_of_le (Nat.le_of_not_lt h), lookup] at less
    · intro h
      exact ⟨l[i].1, by rw [List.drop_eq_getElem_cons h]; simp [lookup]⟩
  have done : ∀ (l : List (K × V)) (i : Nat), ¬ i < l.length → l.drop i = [] :=
    fun l i h => List.drop_eq_nil_of_le (Nat.le_of_not_lt h)
  induction n with
  | zero =>
    intro below above mine theirs size
    have ha : ¬ mine.val < a.entries.val.length := by scalar_tac
    have hb : ¬ theirs.val < b.entries.val.length := by scalar_tac
    have stop : ¬ mine < alloc.vec.Vec.len a.entries := by scalar_tac
    exact ⟨below, above, mine, theirs, by rw [JoinMap.differences_loop]; simp [stop],
      by simp [done _ _ ha, done _ _ hb, lookup, hb], by simp [done _ _ ha, done _ _ hb, lookup, ha]⟩
  | succ n ih =>
    intro below above mine theirs size
    by_cases ha : mine.val < a.entries.val.length
    · by_cases hb : theirs.val < b.entries.val.length
      · by_cases both : below = true ∧ above = true
        · obtain ⟨rfl, rfl⟩ := both
          exact ⟨true, true, mine, theirs, by rw [JoinMap.differences_loop]; simp, by simp, by simp⟩
        · obtain ⟨⟨key, value⟩, ea⟩ : ∃ e, a.entries.val[mine.val] = e := ⟨_, rfl⟩
          obtain ⟨⟨otherKey, other⟩, eb⟩ : ∃ e, b.entries.val[theirs.val] = e := ⟨_, rfl⟩
          have consA := List.drop_eq_getElem_cons ha
          have consB := List.drop_eq_getElem_cons hb
          rw [ea] at consA
          rw [eb] at consB
          have aboveA : ∀ e ∈ a.entries.val.drop (mine.val + 1), key < e.1 := by
            have := List.Pairwise.sublist (List.drop_sublist mine.val _) sortedA
            rw [consA] at this
            exact (List.pairwise_cons.1 this).1
          have aboveB : ∀ e ∈ b.entries.val.drop (theirs.val + 1), otherKey < e.1 := by
            have := List.Pairwise.sublist (List.drop_sublist theirs.val _) sortedB
            rw [consB] at this
            exact (List.pairwise_cons.1 this).1
          have goA : mine < alloc.vec.Vec.len a.entries := by scalar_tac
          have goB : theirs < alloc.vec.Vec.len b.entries := by scalar_tac
          obtain ⟨mine1, hm, mv⟩ := add_one mine (by scalar_tac)
          obtain ⟨theirs1, ht, tv⟩ := add_one theirs (by scalar_tac)
          have run : JoinMap.differences_loop ordK ordV a b below above mine theirs =
              (match compare key otherKey with
              | .lt => JoinMap.differences_loop ordK ordV a b below true mine1 theirs
              | .eq => JoinMap.differences_loop ordK ordV a b (below || decide (value < other))
                  (above || decide (other < value)) mine1 theirs1
              | .gt => JoinMap.differences_loop ordK ordV a b true above mine theirs1) := by
            rw [JoinMap.differences_loop]
            simp only [ite_eq_left goA, ite_eq_left goB, index_ok _ _ ha, index_ok _ _ hb, ea, eb, bind_ok,
              hm, ht, lawfulK.cmp, lawfulV.cmp]
            rcases lt_trichotomy value other with h | h | h
            · have := not_lt_of_gt h
              cases below <;> cases above <;> first
                | exact absurd ⟨rfl, rfl⟩ both
                | (rcases hc : compare key otherKey <;> simp [hc, compare_lt_iff_lt.2 h, h, this])
            · cases below <;> cases above <;> first
                | exact absurd ⟨rfl, rfl⟩ both
                | (rcases hc : compare key otherKey <;> simp [hc, h])
            · have := not_lt_of_gt h
              cases below <;> cases above <;> first
                | exact absurd ⟨rfl, rfl⟩ both
                | (rcases hc : compare key otherKey <;> simp [hc, compare_gt_iff_gt.2 h, h, this])
          rw [run]
          rcases lt_trichotomy key otherKey with h | h | h
          · obtain ⟨b', a', m', t', hr, hb', ha'⟩ := ih below true mine1 theirs (by scalar_tac)
            have rest : ∀ e ∈ b.entries.val.drop theirs.val, key < e.1 := by
              rw [consB]; simp only [List.mem_cons, forall_eq_or_imp]
              exact ⟨h, fun e he => lt_trans h (aboveB e he)⟩
            obtain ⟨left, right⟩ := lt_only_left (a.entries.val.drop (mine.val + 1)) _ key value rest
            rw [mv] at hb' ha'
            exact ⟨b', a', m', t', by simp only [compare_lt_iff_lt.2 h, hr], by rw [hb', consA, left],
              by rw [ha', consA]; simp [right]⟩
          · subst h
            obtain ⟨b', a', m', t', hr, hb', ha'⟩ := ih (below || decide (value < other))
              (above || decide (other < value)) mine1 theirs1 (by scalar_tac)
            rw [mv, tv] at hb' ha'
            exact ⟨b', a', m', t', by simp only [compare_eq_iff_eq.2 rfl, hr],
              by rw [hb', consA, consB, lt_cons _ _ _ _ _ aboveA aboveB]; simp [or_assoc],
              by rw [ha', consA, consB, lt_cons _ _ _ _ _ aboveB aboveA]; simp [or_assoc]⟩
          · obtain ⟨b', a', m', t', hr, hb', ha'⟩ := ih true above mine theirs1 (by scalar_tac)
            have rest : ∀ e ∈ a.entries.val.drop mine.val, otherKey < e.1 := by
              rw [consA]; simp only [List.mem_cons, forall_eq_or_imp]
              exact ⟨h, fun e he => lt_trans h (aboveA e he)⟩
            obtain ⟨left, right⟩ := lt_only_left (b.entries.val.drop (theirs.val + 1)) _ otherKey other rest
            rw [tv] at hb' ha'
            exact ⟨b', a', m', t', by simp only [compare_gt_iff_gt.2 h, hr],
              by rw [hb', consB]; simp [right], by rw [ha', consB, left]⟩
      · have goA : mine < alloc.vec.Vec.len a.entries := by scalar_tac
        have stop : ¬ theirs < alloc.vec.Vec.len b.entries := by scalar_tac
        exact ⟨below, above, mine, theirs, by rw [JoinMap.differences_loop]; simp [goA, stop],
          by simp [done _ _ hb, lookup, hb], by simp [done _ _ hb, lookup, some_lt]⟩
    · have stop : ¬ mine < alloc.vec.Vec.len a.entries := by scalar_tac
      exact ⟨below, above, mine, theirs, by rw [JoinMap.differences_loop]; simp [stop],
        by simp [done _ _ ha, lookup, some_lt], by simp [done _ _ ha, lookup, ha]⟩

theorem differences_ok (lawfulK : LawfulOrd ordK) (lawfulV : LawfulOrd ordV) (a b : JoinMap K V)
    (sortedA : Sorted a.entries.val) (sortedB : Sorted b.entries.val) :
    ∃ below above, JoinMap.differences ordK cloneK ordV copyV a b = ok (below, above) ∧
      (below = true ↔ ∃ k, lookup a.entries.val k < lookup b.entries.val k) ∧
      (above = true ↔ ∃ k, lookup b.entries.val k < lookup a.entries.val k) := by
  obtain ⟨b', a', m', t', hr, hb, ha⟩ := differences_loop_ok ordK ordV lawfulK lawfulV a b sortedA
    sortedB _ false false 0#usize 0#usize le_rfl
  have zero : (0#usize).val = 0 := by simp
  simp only [Bool.false_eq_true, false_or, zero, List.drop_zero] at hb ha
  refine ⟨b' || decide (t'.val < b.entries.val.length), a' || decide (m'.val < a.entries.val.length),
    ?_, by simpa using hb, by simpa using ha⟩
  simp only [JoinMap.differences, hr, bind_ok]
  by_cases h : t'.val < b.entries.val.length <;> by_cases h' : m'.val < a.entries.val.length <;>
    simp [h, h']

/- The laws of `merge`. A merge succeeds exactly if its keys fit into a `Vec`. -/

def keys (l : List (K × V)) : Finset K := (l.map Prod.fst).toFinset

omit [LinearOrder V] in
theorem mem_keys (l : List (K × V)) (k : K) : k ∈ keys l ↔ lookup l k ≠ ⊥ := by
  rw [Ne, lookup_missing]; simp [keys]

theorem total_keys (a b : List (K × V)) (sa : Sorted a) (sb : Sorted b) :
    a.length + missing a b = (keys a ∪ keys b).card := by
  have nodup : ∀ l : List (K × V), Sorted l → (l.map Prod.fst).Nodup := fun l s =>
    List.pairwise_map.2 (List.Pairwise.imp (fun h => ne_of_lt h) s)
  have ha : a.length = (keys a).card := by
    rw [keys, List.toFinset_card_of_nodup (nodup a sa), List.length_map]
  have hb : missing a b = (keys b \ keys a).card := by
    have sub : keys (b.filter (fun entry => decide (lookup a entry.1 = ⊥))) = keys b \ keys a := by
      ext k
      simp only [Finset.mem_sdiff, mem_keys a]
      simp only [keys, List.mem_toFinset, List.mem_map, List.mem_filter, decide_eq_true_eq, not_not]
      constructor
      · rintro ⟨e, ⟨he, absent⟩, rfl⟩; exact ⟨⟨e, he, rfl⟩, absent⟩
      · rintro ⟨⟨e, he, rfl⟩, absent⟩; exact ⟨e, ⟨he, absent⟩, rfl⟩
    rw [← sub, keys, List.toFinset_card_of_nodup, List.length_map, missing]
    exact nodup _ (List.Pairwise.filter _ sb)
  rw [ha, hb, add_comm, Finset.card_sdiff_add_card, Finset.union_comm]

section Laws

variable (lawfulK : LawfulOrd ordK) (lawfulC : LawfulClone cloneK) (lawfulV : LawfulOrd ordV)
include lawfulK lawfulC lawfulV

theorem merge_total (a b : JoinMap K V) (sa : Sorted a.entries.val) (sb : Sorted b.entries.val)
    (fits : (keys a.entries.val ∪ keys b.entries.val).card ≤ Usize.max) :
    ∃ changed r, JoinMap.merge ordK cloneK ordV copyV a b = ok (changed, r) := by
  rcases merge_outcome ordK cloneK ordV copyV lawfulK lawfulC lawfulV a b sa sb with
    ⟨c, r, h, -⟩ | ⟨full, -⟩
  · exact ⟨c, r, h⟩
  · rw [total_keys _ _ sa sb] at full; exact absurd fits (Nat.not_le_of_lt full)

/- What an accepted merge says. -/
theorem merge_ok (a b r : JoinMap K V) (changed : Bool) (sa : Sorted a.entries.val)
    (sb : Sorted b.entries.val) (h : JoinMap.merge ordK cloneK ordV copyV a b = ok (changed, r)) :
    Merged a.entries.val b.entries.val false changed r.entries.val ∧
      keys r.entries.val = keys a.entries.val ∪ keys b.entries.val ∧
      (keys a.entries.val ∪ keys b.entries.val).card ≤ Usize.max := by
  rcases merge_outcome ordK cloneK ordV copyV lawfulK lawfulC lawfulV a b sa sb with
    ⟨c, r', h', merged⟩ | ⟨-, e, he⟩
  · rw [h] at h'
    simp only [ok.injEq, Prod.mk.injEq] at h'
    obtain ⟨rfl, rfl⟩ := h'
    refine ⟨merged, ?_, ?_⟩
    · ext k; simp only [Finset.mem_union, mem_keys, merged.lookup, ne_eq, max_eq_bot]; tauto
    · rw [← total_keys _ _ sa sb, ← merged.length]; exact r.entries.property
  · rw [h] at he; simp at he

theorem merge_idempotent (a : JoinMap K V) (sa : Sorted a.entries.val) :
    JoinMap.merge ordK cloneK ordV copyV a a = ok (false, a) := by
  have fits : (keys a.entries.val ∪ keys a.entries.val).card ≤ Usize.max := by
    rw [← total_keys _ _ sa sa]
    have none : missing a.entries.val a.entries.val = 0 := by
      simp only [missing, List.length_eq_zero_iff, List.filter_eq_nil_iff, decide_eq_true_eq]
      exact fun e he h => (lookup_missing _ _).1 h e he rfl
    rw [none]; exact a.entries.property
  obtain ⟨c, r, h⟩ := merge_total ordK cloneK ordV copyV lawfulK lawfulC lawfulV a a sa sa fits
  obtain ⟨merged, -, -⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV a a r c sa sa h
  have same : r = a := joinMap_ext _ _ merged.sorted sa fun k => by rw [merged.lookup, max_self]
  have quiet : c = false := by
    have := merged.changed; simpa using this
  rw [h, same, quiet]

theorem merge_commutative (a b r : JoinMap K V) (changed : Bool) (sa : Sorted a.entries.val)
    (sb : Sorted b.entries.val) (h : JoinMap.merge ordK cloneK ordV copyV a b = ok (changed, r)) :
    ∃ changed', JoinMap.merge ordK cloneK ordV copyV b a = ok (changed', r) := by
  obtain ⟨m1, -, fits⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV a b r _ sa sb h
  rw [Finset.union_comm] at fits
  obtain ⟨c, r', h'⟩ := merge_total ordK cloneK ordV copyV lawfulK lawfulC lawfulV b a sb sa fits
  obtain ⟨m2, -, -⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV b a r' _ sb sa h'
  have same : r' = r := joinMap_ext _ _ m2.sorted m1.sorted fun k => by
    rw [m1.lookup, m2.lookup, max_comm]
  exact ⟨c, by rw [h', same]⟩

theorem merge_associative (a b c ab r : JoinMap K V) (x y : Bool) (sa : Sorted a.entries.val)
    (sb : Sorted b.entries.val) (sc : Sorted c.entries.val)
    (h1 : JoinMap.merge ordK cloneK ordV copyV a b = ok (x, ab))
    (h2 : JoinMap.merge ordK cloneK ordV copyV ab c = ok (y, r)) :
    ∃ z w bc, JoinMap.merge ordK cloneK ordV copyV b c = ok (z, bc) ∧
      JoinMap.merge ordK cloneK ordV copyV a bc = ok (w, r) := by
  obtain ⟨m1, k1, -⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV a b ab _ sa sb h1
  obtain ⟨m2, -, fits⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV ab c r _ m1.sorted sc h2
  rw [k1, Finset.union_assoc] at fits
  obtain ⟨z, bc, h3⟩ := merge_total ordK cloneK ordV copyV lawfulK lawfulC lawfulV b c sb sc
    (le_trans (Finset.card_le_card Finset.subset_union_right) fits)
  obtain ⟨m3, k3, -⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV b c bc _ sb sc h3
  obtain ⟨w, r', h4⟩ := merge_total ordK cloneK ordV copyV lawfulK lawfulC lawfulV a bc sa m3.sorted
    (by rw [k3]; exact fits)
  obtain ⟨m4, -, -⟩ := merge_ok ordK cloneK ordV copyV lawfulK lawfulC lawfulV a bc r' _ sa m3.sorted h4
  have same : r' = r := joinMap_ext _ _ m4.sorted m2.sorted fun k => by
    rw [m4.lookup, m3.lookup, m2.lookup, m1.lookup, max_assoc]
  exact ⟨z, w, bc, h3, by rw [h4, same]⟩

end Laws

end DistributedDataDomain.JoinMap
