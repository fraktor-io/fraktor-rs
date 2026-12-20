import RestartHistory.Funs
import Address.Spec
import Address.Proofs

/-!
Algebraic Trait Laws (reflexivity, antisymmetry, transitivity, totality, and
`Ord` / `PartialOrd`-to-`Eq` coherence) for the hand-written `PartialOrd` / `Ord`
and derived `PartialEq` / `Eq` implementations of
`crates/fraktor-actor-kernel-domain/src/actor/address.rs`, refining
`compareAddresses` in `crates/fraktor-actor/specs/actor_address.qnt`.
-/

namespace Address.TraitLaws

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustAddress := actor.address.Address

/-- Every string field of `a` fits within Rust's `usize::MAX` byte-length bound. -/
def AddressFits (a : RustAddress) : Prop :=
  a.protocol.toByteArray.size ≤ Usize.max ∧
  a.system.toByteArray.size ≤ Usize.max ∧
  (match a.host with
    | none => True
    | some h => h.toByteArray.size ≤ Usize.max)

/-- Pure UTF-16 comparison key extracted from an `Address`. -/
def addressKey (a : RustAddress) : List U16 × List U16 × Option (List U16) × Option U16 :=
  (a.protocol.toList.flatMap utf16UnitsOfChar,
   a.system.toList.flatMap utf16UnitsOfChar,
   a.host.map (fun h => h.toList.flatMap utf16UnitsOfChar),
   a.port)

/-! ## Pure UTF-8 / UTF-16 encoding round-trip and injectivity -/

private theorem byteArray_toList_loop (bs : ByteArray) :
    ∀ (k i : Nat) (r : List UInt8), bs.size - i = k → i ≤ bs.size →
      ByteArray.toList.loop bs i r = r.reverse ++ bs.data.toList.drop i
  | 0, i, r, hk, hle => by
    have hnot : ¬ (i < bs.size) := by scalar_tac
    have heq : i = bs.size := by scalar_tac
    have hdrop : bs.data.toList.drop bs.size = [] :=
      List.drop_eq_nil_of_le (by rw [Array.length_toList]; exact Nat.le_refl _)
    unfold ByteArray.toList.loop
    simp only [hnot, ↓reduceIte, heq, hdrop, List.append_nil]
  | k + 1, i, r, hk, hle => by
    have hlt : i < bs.size := by scalar_tac
    have hltData : i < bs.data.toList.length := by rw [Array.length_toList]; exact hlt
    have hget : bs.get! i = bs.data.toList[i]'hltData := by
      cases bs with
      | mk data =>
        have hltArr : i < data.size := hlt
        simp [ByteArray.get!, getElem!_pos, hltArr]
    unfold ByteArray.toList.loop
    simp only [hlt, ↓reduceIte]
    rw [byteArray_toList_loop bs k (i + 1) (bs.get! i :: r) (by scalar_tac) (by scalar_tac)]
    rw [List.reverse_cons, List.append_assoc, List.singleton_append, hget, ← List.drop_eq_getElem_cons]

private theorem byteArray_toList_eq (bs : ByteArray) : bs.toList = bs.data.toList := by
  simpa [ByteArray.toList] using byteArray_toList_loop bs bs.size 0 [] (Nat.sub_zero _) (Nat.zero_le _)

private theorem fromUTF8?_toByteArray (s : String) : String.fromUTF8? s.toByteArray = some s := by
  unfold String.fromUTF8?
  rw [dite_eq_left s.isValidUTF8]
  rfl

private theorem slice_from_val {α : Type _} :
    ∀ (l : List α) (h : l.length ≤ Usize.max), (Slice.from l h).val = l
  | [], _ => rfl
  | x :: xs, h => by
    have hxs : xs.length ≤ Usize.max := Nat.le_of_succ_le h
    change x :: (Slice.from xs hxs).val = x :: xs
    rw [slice_from_val xs hxs]

private theorem as_str_and_encode (s : String) (hfit : s.toByteArray.size ≤ Usize.max) :
    ∃ raw, alloc.string.String.as_str s = ok raw ∧
      core.str.Str.encode_utf16 raw = ok (s.toList.flatMap utf16UnitsOfChar) := by
  let bytes : List U8 :=
    s.toByteArray.toList.map (fun b => UScalar.ofNatCore b.toNat b.toNat_lt : UInt8 → U8)
  have hlen : bytes.length ≤ Usize.max := by
    show (s.toByteArray.toList.map (fun b => UScalar.ofNatCore b.toNat b.toNat_lt : UInt8 → U8)).length ≤ Usize.max
    rw [List.length_map, byteArray_toList_eq, Array.length_toList]
    exact hfit
  refine ⟨Slice.from bytes hlen, ?_, ?_⟩
  · unfold alloc.string.String.as_str
    simp only [bytes, hlen, ↓reduceDIte]
  · unfold core.str.Str.encode_utf16 alloc.string.String.Insts.CoreConvertFromShared0Str.from
    have hslice : (Slice.from bytes hlen).val = bytes := slice_from_val bytes hlen
    have hmap :
        (Slice.from bytes hlen).val.map (fun b => UInt8.ofNat b.val) = s.toByteArray.data.toList := by
      rw [hslice]
      simp [bytes, byteArray_toList_eq, List.map_map, Function.comp_def,
        UScalar.ofNatCore_val_eq, UInt8.ofNat_toNat]
    have hba :
        ByteArray.mk ((Slice.from bytes hlen).val.map (fun b => UInt8.ofNat b.val)).toArray =
          s.toByteArray := by
      rw [hmap, Array.toArray_toList]
    rw [hba]
    dsimp only
    rw [fromUTF8?_toByteArray]
    rfl

private theorem utf16Unit_val_of_lt {n : Nat} (h : n < 65536) :
    (utf16Unit n).val = n := by
  simp [utf16Unit, UScalar.ofNatCore_val_eq, Nat.mod_eq_of_lt h]

private theorem utf16UnitsOfChar_ne_nil (c : Char) : utf16UnitsOfChar c ≠ [] := by
  unfold utf16UnitsOfChar
  dsimp only
  split <;> simp

private theorem utf16UnitsOfChar_flatMap_injective :
    ∀ (cs ds : List Char),
      cs.flatMap utf16UnitsOfChar = ds.flatMap utf16UnitsOfChar → cs = ds
  | [], [], _ => rfl
  | [], d :: ds, h => by
    simp only [List.flatMap_nil, List.flatMap_cons] at h
    have hne := utf16UnitsOfChar_ne_nil d
    cases hdu : utf16UnitsOfChar d with
    | nil => exact absurd hdu hne
    | cons u us => rw [hdu, List.cons_append] at h; cases h
  | c :: cs, [], h => by
    simp only [List.flatMap_nil, List.flatMap_cons] at h
    have hne := utf16UnitsOfChar_ne_nil c
    cases hcu : utf16UnitsOfChar c with
    | nil => exact absurd hcu hne
    | cons u us => rw [hcu, List.cons_append] at h; cases h
  | c :: cs, d :: ds, h => by
    have hcv : c.val.toNat < 55296 ∨ (57343 < c.val.toNat ∧ c.val.toNat < 1114112) := c.valid
    have hdv : d.val.toNat < 55296 ∨ (57343 < d.val.toNat ∧ d.val.toNat < 1114112) := d.valid
    simp only [List.flatMap_cons, utf16UnitsOfChar] at h
    split at h <;> split at h
    · rename_i hc hd
      simp only [List.singleton_append, List.cons.injEq] at h
      have hval : c.val.toNat = d.val.toNat := by
        have hu := congrArg UScalar.val h.1
        rwa [utf16Unit_val_of_lt hc, utf16Unit_val_of_lt hd] at hu
      have hcd : c = d := Char.ext (UInt32.toNat_inj.mp hval)
      have htl : cs = ds := utf16UnitsOfChar_flatMap_injective cs ds h.2
      rw [hcd, htl]
    · rename_i hc hd
      simp only [List.cons_append, List.nil_append, List.cons.injEq] at h
      have hdiv_lt : (d.val.toNat - 65536) / 1024 < 1024 :=
        Nat.div_lt_of_lt_mul (by rcases hdv with h1 | ⟨_, h2⟩ <;> scalar_tac)
      have hhigh_lt : 55296 + (d.val.toNat - 65536) / 1024 < 65536 := by scalar_tac
      have hu := congrArg UScalar.val h.1
      rw [utf16Unit_val_of_lt hc, utf16Unit_val_of_lt hhigh_lt] at hu
      rcases hcv with h1 | ⟨h1, _⟩ <;> scalar_tac
    · rename_i hc hd
      simp only [List.cons_append, List.nil_append, List.cons.injEq] at h
      have hdiv_lt : (c.val.toNat - 65536) / 1024 < 1024 :=
        Nat.div_lt_of_lt_mul (by rcases hcv with h1 | ⟨_, h2⟩ <;> scalar_tac)
      have hhigh_lt : 55296 + (c.val.toNat - 65536) / 1024 < 65536 := by scalar_tac
      have hu := congrArg UScalar.val h.1
      rw [utf16Unit_val_of_lt hhigh_lt, utf16Unit_val_of_lt hd] at hu
      rcases hdv with h2 | ⟨h2, _⟩ <;> scalar_tac
    · rename_i hc hd
      simp only [List.cons_append, List.nil_append, List.cons.injEq] at h
      have hdivc_lt : (c.val.toNat - 65536) / 1024 < 1024 :=
        Nat.div_lt_of_lt_mul (by rcases hcv with h1 | ⟨_, h2⟩ <;> scalar_tac)
      have hdivd_lt : (d.val.toNat - 65536) / 1024 < 1024 :=
        Nat.div_lt_of_lt_mul (by rcases hdv with h1 | ⟨_, h2⟩ <;> scalar_tac)
      have hhc_lt : 55296 + (c.val.toNat - 65536) / 1024 < 65536 := by scalar_tac
      have hhd_lt : 55296 + (d.val.toNat - 65536) / 1024 < 65536 := by scalar_tac
      have hlc_lt : 56320 + (c.val.toNat - 65536) % 1024 < 65536 := by
        have : (c.val.toNat - 65536) % 1024 < 1024 := Nat.mod_lt _ (by decide)
        scalar_tac
      have hld_lt : 56320 + (d.val.toNat - 65536) % 1024 < 65536 := by
        have : (d.val.toNat - 65536) % 1024 < 1024 := Nat.mod_lt _ (by decide)
        scalar_tac
      have hhi := congrArg UScalar.val h.1
      rw [utf16Unit_val_of_lt hhc_lt, utf16Unit_val_of_lt hhd_lt] at hhi
      have hlo := congrArg UScalar.val h.2.1
      rw [utf16Unit_val_of_lt hlc_lt, utf16Unit_val_of_lt hld_lt] at hlo
      have hdiv : (c.val.toNat - 65536) / 1024 = (d.val.toNat - 65536) / 1024 := by scalar_tac
      have hmod : (c.val.toNat - 65536) % 1024 = (d.val.toNat - 65536) % 1024 := by scalar_tac
      have hoff : c.val.toNat - 65536 = d.val.toNat - 65536 := by
        have hc_eq := Nat.div_add_mod (c.val.toNat - 65536) 1024
        have hd_eq := Nat.div_add_mod (d.val.toNat - 65536) 1024
        rw [← hc_eq, ← hd_eq, hdiv, hmod]
      have hval : c.val.toNat = d.val.toNat := by scalar_tac
      have hcd : c = d := Char.ext (UInt32.toNat_inj.mp hval)
      have htl : cs = ds := utf16UnitsOfChar_flatMap_injective cs ds h.2.2
      rw [hcd, htl]

private theorem string_utf16_injective {s t : String}
    (h : s.toList.flatMap utf16UnitsOfChar = t.toList.flatMap utf16UnitsOfChar) : s = t :=
  String.toList_injective (utf16UnitsOfChar_flatMap_injective s.toList t.toList h)

private theorem option_utf16_injective {a b : Option String}
    (h : a.map (fun s => s.toList.flatMap utf16UnitsOfChar) =
         b.map (fun s => s.toList.flatMap utf16UnitsOfChar)) : a = b := by
  cases a <;> cases b <;> simp at h ⊢
  exact string_utf16_injective h

private theorem addressKey_injective {a b : RustAddress}
    (h : addressKey a = addressKey b) : a = b := by
  cases a with
  | mk pa sa ha na =>
    cases b with
    | mk pb sb hb nb =>
      simp only [addressKey, Prod.mk.injEq] at h
      rcases h with ⟨hp, hs, hh, hn⟩
      rw [string_utf16_injective hp, string_utf16_injective hs, option_utf16_injective hh, hn]

/-! ## Pure algebraic order laws on `Address.Spec` -/

private theorem compare_nat_refl (n : Nat) : compare n n = .eq := by
  simp [compare, compareOfLessAndEq]

private theorem compare_nat_swap (a b : Nat) : compare b a = (compare a b).swap := by
  simp only [compare, compareOfLessAndEq]
  split_ifs <;> first | rfl | (exfalso; scalar_tac)

private theorem compare_nat_eq_iff (a b : Nat) : compare a b = .eq ↔ a = b := by
  simp only [compare, compareOfLessAndEq]
  by_cases hlt : a < b
  · simp only [hlt, ↓reduceIte]
    exact ⟨fun h => by cases h, fun h => absurd (h ▸ hlt) (Nat.lt_irrefl a)⟩
  · by_cases heq : a = b
    · simp [hlt, heq]
    · simp only [hlt, heq, ↓reduceIte]
      exact ⟨fun h => by cases h, fun h => absurd h heq⟩

private theorem compare_nat_lt_trans {a b c : Nat}
    (hab : compare a b = .lt) (hbc : compare b c = .lt) : compare a c = .lt := by
  have h1 : a < b := by
    simp only [compare, compareOfLessAndEq] at hab
    by_cases h : a < b
    · exact h
    · simp only [h, ↓reduceIte] at hab
      split at hab <;> cases hab
  have h2 : b < c := by
    simp only [compare, compareOfLessAndEq] at hbc
    by_cases h : b < c
    · exact h
    · simp only [h, ↓reduceIte] at hbc
      split at hbc <;> cases hbc
  have h3 : a < c := Nat.lt_trans h1 h2
  simp [compare, compareOfLessAndEq, h3]

private theorem orderUnits_refl : ∀ xs : List U16, Spec.orderUnits xs xs = .eq
  | [] => rfl
  | x :: xs => by simp [Spec.orderUnits, orderUnits_refl xs]

private theorem orderUnits_swap : ∀ xs ys : List U16,
    Spec.orderUnits ys xs = (Spec.orderUnits xs ys).swap
  | [], [] => rfl
  | [], _ :: _ => rfl
  | _ :: _, [] => rfl
  | x :: xs, y :: ys => by
    unfold Spec.orderUnits
    by_cases h : x.val = y.val
    · have h' : y.val = x.val := h.symm
      simp only [h, h', ↓reduceIte]
      exact orderUnits_swap xs ys
    · have h' : y.val ≠ x.val := Ne.symm h
      simp only [h, h', ↓reduceIte]
      exact compare_nat_swap x.val y.val

private theorem orderUnits_eq_iff : ∀ xs ys : List U16, Spec.orderUnits xs ys = .eq ↔ xs = ys
  | [], [] => by simp [Spec.orderUnits]
  | [], _ :: _ => by simp [Spec.orderUnits]
  | _ :: _, [] => by simp [Spec.orderUnits]
  | x :: xs, y :: ys => by
    unfold Spec.orderUnits
    by_cases h : x.val = y.val
    · simp [orderUnits_eq_iff xs ys, UScalar.eq_of_val_eq h]
    · have hcmp : compare x.val y.val ≠ .eq := by
        intro heq
        exact h ((compare_nat_eq_iff x.val y.val).mp heq)
      have hne : x ≠ y := fun hxy => h (congrArg UScalar.val hxy)
      simp [h, hcmp, hne]

private theorem orderUnits_lt_trans : ∀ xs ys zs : List U16,
    Spec.orderUnits xs ys = .lt → Spec.orderUnits ys zs = .lt → Spec.orderUnits xs zs = .lt
  | [], [], _, h1, _ => by simp [Spec.orderUnits] at h1
  | [], _ :: _, [], _, h2 => by simp [Spec.orderUnits] at h2
  | [], _ :: _, _ :: _, _, _ => rfl
  | _ :: _, [], _, h1, _ => by simp [Spec.orderUnits] at h1
  | _ :: _, _ :: _, [], _, h2 => by simp [Spec.orderUnits] at h2
  | x :: xs, y :: ys, z :: zs, h1, h2 => by
    simp only [Spec.orderUnits] at h1 h2 ⊢
    by_cases hxy : x.val = y.val <;> by_cases hyz : y.val = z.val
    · simp only [hxy, hyz, ↓reduceIte] at h1 h2 ⊢
      exact orderUnits_lt_trans xs ys zs h1 h2
    · simp only [hxy, hyz, ↓reduceIte] at h1 h2 ⊢
      exact h2
    · have hxz : x.val ≠ z.val := fun h => hxy (h.trans hyz.symm)
      simp only [hyz, hxz, ↓reduceIte] at h1 h2 ⊢
      exact h1
    · simp only [hxy, hyz, ↓reduceIte] at h1 h2
      have hlt : compare x.val z.val = .lt := compare_nat_lt_trans h1 h2
      have hxz : x.val ≠ z.val := fun heq => by
        rw [heq, compare_nat_refl] at hlt
        cases hlt
      simp [hxz, hlt]

private theorem compareOptionUnits_refl (x : Option (List U16)) :
    Spec.compareOptionUnits x x = .eq := by
  cases x with
  | none => rfl
  | some xs => exact orderUnits_refl xs

private theorem compareOptionUnits_swap (x y : Option (List U16)) :
    Spec.compareOptionUnits y x = (Spec.compareOptionUnits x y).swap := by
  cases x <;> cases y
  · rfl
  · rfl
  · rfl
  · exact orderUnits_swap _ _

private theorem compareOptionUnits_eq_iff (x y : Option (List U16)) :
    Spec.compareOptionUnits x y = .eq ↔ x = y := by
  cases x <;> cases y <;> simp [Spec.compareOptionUnits, orderUnits_eq_iff]

private theorem compareOptionUnits_lt_trans (x y z : Option (List U16))
    (h1 : Spec.compareOptionUnits x y = .lt) (h2 : Spec.compareOptionUnits y z = .lt) :
    Spec.compareOptionUnits x z = .lt := by
  cases x <;> cases y <;> cases z <;> simp [Spec.compareOptionUnits] at h1 h2 ⊢
  exact orderUnits_lt_trans _ _ _ h1 h2

private theorem compareOptionU16_refl (x : Option U16) :
    Spec.compareOptionU16 x x = .eq := by
  cases x with
  | none => rfl
  | some v => exact compare_nat_refl v.val

private theorem compareOptionU16_swap (x y : Option U16) :
    Spec.compareOptionU16 y x = (Spec.compareOptionU16 x y).swap := by
  cases x <;> cases y
  · rfl
  · rfl
  · rfl
  · exact compare_nat_swap _ _

private theorem compareOptionU16_eq_iff (x y : Option U16) :
    Spec.compareOptionU16 x y = .eq ↔ x = y := by
  cases x <;> cases y <;> simp [Spec.compareOptionU16]
  exact ⟨UScalar.eq_of_val_eq, congrArg UScalar.val⟩

private theorem compareOptionU16_lt_trans (x y z : Option U16)
    (h1 : Spec.compareOptionU16 x y = .lt) (h2 : Spec.compareOptionU16 y z = .lt) :
    Spec.compareOptionU16 x z = .lt := by
  cases x <;> cases y <;> cases z <;> simp [Spec.compareOptionU16] at h1 h2 ⊢
  exact compare_nat_lt_trans h1 h2

private theorem firstDifferent_swap (p s h n : Ordering) :
    Spec.firstDifferent p.swap s.swap h.swap n.swap = (Spec.firstDifferent p s h n).swap := by
  cases p <;> cases s <;> cases h <;> cases n <;> rfl

private theorem firstDifferent_eq_iff (p s h n : Ordering) :
    Spec.firstDifferent p s h n = .eq ↔ p = .eq ∧ s = .eq ∧ h = .eq ∧ n = .eq := by
  cases p <;> cases s <;> cases h <;> cases n <;> decide

private theorem compareAddressKey_refl
    (k : List U16 × List U16 × Option (List U16) × Option U16) :
    Spec.compareAddressKey k k = .eq := by
  simp [Spec.compareAddressKey, Spec.firstDifferent,
    orderUnits_refl, compareOptionUnits_refl, compareOptionU16_refl]

private theorem compareAddressKey_swap
    (k₁ k₂ : List U16 × List U16 × Option (List U16) × Option U16) :
    Spec.compareAddressKey k₂ k₁ = (Spec.compareAddressKey k₁ k₂).swap := by
  unfold Spec.compareAddressKey
  rw [orderUnits_swap, orderUnits_swap, compareOptionUnits_swap, compareOptionU16_swap,
    firstDifferent_swap]

private theorem compareAddressKey_eq_iff
    (k₁ k₂ : List U16 × List U16 × Option (List U16) × Option U16) :
    Spec.compareAddressKey k₁ k₂ = .eq ↔ k₁ = k₂ := by
  rcases k₁ with ⟨p₁, s₁, h₁, n₁⟩
  rcases k₂ with ⟨p₂, s₂, h₂, n₂⟩
  simp [Spec.compareAddressKey, firstDifferent_eq_iff,
    orderUnits_eq_iff, compareOptionUnits_eq_iff, compareOptionU16_eq_iff]

private theorem compareAddressKey_lt_trans
    (k₁ k₂ k₃ : List U16 × List U16 × Option (List U16) × Option U16)
    (h12 : Spec.compareAddressKey k₁ k₂ = .lt)
    (h23 : Spec.compareAddressKey k₂ k₃ = .lt) :
    Spec.compareAddressKey k₁ k₃ = .lt := by
  rcases k₁ with ⟨p₁, s₁, h₁, n₁⟩
  rcases k₂ with ⟨p₂, s₂, h₂, n₂⟩
  rcases k₃ with ⟨p₃, s₃, h₃, n₃⟩
  simp only [Spec.compareAddressKey, Spec.firstDifferent] at h12 h23 ⊢
  cases hp12 : Spec.orderUnits p₁ p₂ <;> cases hp23 : Spec.orderUnits p₂ p₃
  · have hp13 := orderUnits_lt_trans p₁ p₂ p₃ hp12 hp23
    simp [hp13]
  · have hp23_eq : p₂ = p₃ := (orderUnits_eq_iff p₂ p₃).mp hp23
    simp [hp23_eq ▸ hp12]
  · simp [hp23] at h23
  · have hp12_eq : p₁ = p₂ := (orderUnits_eq_iff p₁ p₂).mp hp12
    simp [hp12_eq, hp23]
  · have hp12_eq : p₁ = p₂ := (orderUnits_eq_iff p₁ p₂).mp hp12
    have hp23_eq : p₂ = p₃ := (orderUnits_eq_iff p₂ p₃).mp hp23
    have hp13 : Spec.orderUnits p₁ p₃ = .eq := by rw [hp12_eq, hp23_eq]; exact orderUnits_refl p₃
    simp only [hp12, hp23, hp13, ne_eq, not_true_eq_false, ↓reduceIte] at h12 h23 ⊢
    cases hs12 : Spec.orderUnits s₁ s₂ <;> cases hs23 : Spec.orderUnits s₂ s₃
    · have hs13 := orderUnits_lt_trans s₁ s₂ s₃ hs12 hs23
      simp [hs13]
    · have hs23_eq : s₂ = s₃ := (orderUnits_eq_iff s₂ s₃).mp hs23
      simp [hs23_eq ▸ hs12]
    · simp [hs23] at h23
    · have hs12_eq : s₁ = s₂ := (orderUnits_eq_iff s₁ s₂).mp hs12
      simp [hs12_eq, hs23]
    · have hs12_eq : s₁ = s₂ := (orderUnits_eq_iff s₁ s₂).mp hs12
      have hs23_eq : s₂ = s₃ := (orderUnits_eq_iff s₂ s₃).mp hs23
      have hs13 : Spec.orderUnits s₁ s₃ = .eq := by rw [hs12_eq, hs23_eq]; exact orderUnits_refl s₃
      simp only [hs12, hs23, hs13, not_true_eq_false, ↓reduceIte] at h12 h23 ⊢
      cases hh12 : Spec.compareOptionUnits h₁ h₂ <;> cases hh23 : Spec.compareOptionUnits h₂ h₃
      · have hh13 := compareOptionUnits_lt_trans h₁ h₂ h₃ hh12 hh23
        simp [hh13]
      · have hh23_eq : h₂ = h₃ := (compareOptionUnits_eq_iff h₂ h₃).mp hh23
        simp [hh23_eq ▸ hh12]
      · simp [hh23] at h23
      · have hh12_eq : h₁ = h₂ := (compareOptionUnits_eq_iff h₁ h₂).mp hh12
        simp [hh12_eq, hh23]
      · have hh12_eq : h₁ = h₂ := (compareOptionUnits_eq_iff h₁ h₂).mp hh12
        have hh23_eq : h₂ = h₃ := (compareOptionUnits_eq_iff h₂ h₃).mp hh23
        have hh13 : Spec.compareOptionUnits h₁ h₃ = .eq := by
          rw [hh12_eq, hh23_eq]; exact compareOptionUnits_refl h₃
        simp only [hh12, hh23, hh13, not_true_eq_false, ↓reduceIte] at h12 h23 ⊢
        exact compareOptionU16_lt_trans n₁ n₂ n₃ h12 h23
      · simp [hh23] at h23
      · simp [hh12] at h12
      · simp [hh12] at h12
      · simp [hh12] at h12
    · simp [hs23] at h23
    · simp [hs12] at h12
    · simp [hs12] at h12
    · simp [hs12] at h12
  · simp [hp23] at h23
  · simp [hp12] at h12
  · simp [hp12] at h12
  · simp [hp12] at h12

private theorem compareAddressKey_le_trans
    (k₁ k₂ k₃ : List U16 × List U16 × Option (List U16) × Option U16)
    (h12 : Spec.compareAddressKey k₁ k₂ ≠ .gt)
    (h23 : Spec.compareAddressKey k₂ k₃ ≠ .gt) :
    Spec.compareAddressKey k₁ k₃ ≠ .gt := by
  cases ho12 : Spec.compareAddressKey k₁ k₂
  · cases ho23 : Spec.compareAddressKey k₂ k₃
    · rw [compareAddressKey_lt_trans k₁ k₂ k₃ ho12 ho23]; decide
    · have heq : k₂ = k₃ := (compareAddressKey_eq_iff k₂ k₃).mp ho23
      rw [← heq, ho12]; decide
    · exact absurd ho23 h23
  · have heq : k₁ = k₂ := (compareAddressKey_eq_iff k₁ k₂).mp ho12
    rwa [heq]
  · exact absurd ho12 h12

/-! ## Refinement of extracted `Address` comparison to `Spec.compareAddressKey` -/

private theorem compare_ports_eq (a b : Option U16) :
    core.option.Option.Insts.CoreCmpOrd.cmp core.cmp.OrdU16 a b =
      ok (Spec.compareOptionU16 a b) := by
  cases a <;> cases b <;>
    simp [core.option.Option.Insts.CoreCmpOrd.cmp, Spec.compareOptionU16]

private theorem compare_hosts_refines (a b : Option String)
    (ha : match a with | none => True | some h => h.toByteArray.size ≤ Usize.max)
    (hb : match b with | none => True | some h => h.toByteArray.size ≤ Usize.max) :
    actor.address.Address.compare_hosts a b ⦃ o =>
      o = Spec.compareOptionUnits
        (a.map (fun h => h.toList.flatMap utf16UnitsOfChar))
        (b.map (fun h => h.toList.flatMap utf16UnitsOfChar)) ⦄ := by
  cases a with
  | none =>
    cases b with
    | none => simp [actor.address.Address.compare_hosts, Spec.compareOptionUnits, WP.spec_ok]
    | some hb' => simp [actor.address.Address.compare_hosts, Spec.compareOptionUnits, WP.spec_ok]
  | some ha' =>
    cases b with
    | none => simp [actor.address.Address.compare_hosts, Spec.compareOptionUnits, WP.spec_ok]
    | some hb' =>
      obtain ⟨rawA, hAsStrA, hEncA⟩ := as_str_and_encode ha' ha
      obtain ⟨rawB, hAsStrB, hEncB⟩ := as_str_and_encode hb' hb
      simp only [actor.address.Address.compare_hosts, hAsStrA, hAsStrB, bind_ok,
        Option.map_some, Spec.compareOptionUnits]
      exact Address.Proofs.compare_text_refines rawA rawB _ _ hEncA hEncB

/-- The extracted `Ord::cmp` implementation refines `Spec.compareAddressKey`. -/
theorem cmp_refines (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b) :
    actor.address.Address.Insts.CoreCmpOrd.cmp a b ⦃ o =>
      o = Spec.compareAddressKey (addressKey a) (addressKey b) ⦄ := by
  obtain ⟨pa, hpaStr, hpaEnc⟩ := as_str_and_encode a.protocol ha.1
  obtain ⟨pb, hpbStr, hpbEnc⟩ := as_str_and_encode b.protocol hb.1
  obtain ⟨sa, hsaStr, hsaEnc⟩ := as_str_and_encode a.system ha.2.1
  obtain ⟨sb, hsbStr, hsbEnc⟩ := as_str_and_encode b.system hb.2.1
  simp only [actor.address.Address.Insts.CoreCmpOrd.cmp, actor.address.Address.compare,
    hpaStr, hpbStr, bind_ok]
  apply WP.spec_bind (Address.Proofs.compare_text_refines pa pb _ _ hpaEnc hpbEnc)
  intro op hop
  rw [hop]
  cases hp : Spec.orderUnits (a.protocol.toList.flatMap utf16UnitsOfChar)
      (b.protocol.toList.flatMap utf16UnitsOfChar)
  · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp]
  · simp only [hsaStr, hsbStr, bind_ok]
    apply WP.spec_bind (Address.Proofs.compare_text_refines sa sb _ _ hsaEnc hsbEnc)
    intro os hos
    rw [hos]
    cases hs : Spec.orderUnits (a.system.toList.flatMap utf16UnitsOfChar)
        (b.system.toList.flatMap utf16UnitsOfChar)
    · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp, hs]
    · apply WP.spec_bind (compare_hosts_refines a.host b.host ha.2.2 hb.2.2)
      intro oh hoh
      rw [hoh]
      cases hh : Spec.compareOptionUnits
          (a.host.map (fun h => h.toList.flatMap utf16UnitsOfChar))
          (b.host.map (fun h => h.toList.flatMap utf16UnitsOfChar))
      · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp, hs, hh]
      · simp [compare_ports_eq, WP.spec_ok, Spec.compareAddressKey, addressKey,
          Spec.firstDifferent, hp, hs, hh]
      · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp, hs, hh]
    · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp, hs]
  · simp [WP.spec_ok, Spec.compareAddressKey, addressKey, Spec.firstDifferent, hp]

/-- The extracted `PartialOrd::partial_cmp` implementation refines `some ∘ Spec.compareAddressKey`. -/
theorem partial_cmp_refines (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b) :
    actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp a b ⦃ opt =>
      opt = some (Spec.compareAddressKey (addressKey a) (addressKey b)) ⦄ := by
  unfold actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp
  apply WP.spec_bind (cmp_refines a b ha hb)
  intro o ho
  simp [ho, WP.spec_ok]

/-! ## Trait Laws for `PartialEq` / `Eq` -/

private theorem eq_true_iff (a b : RustAddress) :
    actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a b = ok true ↔ a = b := by
  rw [Address.Proofs.equality_is_fieldwise]
  cases a with
  | mk pa sa ha na =>
    cases b with
    | mk pb sb hb nb =>
      simp

/-- `PartialEq::eq` is reflexive. -/
theorem eq_refl (a : RustAddress) :
    actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a a = ok true :=
  (eq_true_iff a a).mpr rfl

/-- `PartialEq::eq` is symmetric. -/
theorem eq_symm (a b : RustAddress) :
    actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a b =
      actor.address.Address.Insts.CoreCmpPartialEqAddress.eq b a := by
  rw [Address.Proofs.equality_is_fieldwise, Address.Proofs.equality_is_fieldwise]
  congr 1
  rw [decide_eq_decide]
  exact ⟨fun ⟨h1, h2, h3, h4⟩ => ⟨h1.symm, h2.symm, h3.symm, h4.symm⟩,
    fun ⟨h1, h2, h3, h4⟩ => ⟨h1.symm, h2.symm, h3.symm, h4.symm⟩⟩

/-- `PartialEq::eq` is transitive. -/
theorem eq_trans (a b c : RustAddress)
    (hab : actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a b = ok true)
    (hbc : actor.address.Address.Insts.CoreCmpPartialEqAddress.eq b c = ok true) :
    actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a c = ok true := by
  have h1 : a = b := (eq_true_iff a b).mp hab
  have h2 : b = c := (eq_true_iff b c).mp hbc
  exact (eq_true_iff a c).mpr (h1.trans h2)

/-! ## Trait Laws for `Ord` / `PartialOrd` -/

/-- `Ord::cmp` is reflexive: `a.cmp(a) == Equal`. -/
theorem cmp_refl (a : RustAddress) (ha : AddressFits a) :
    actor.address.Address.Insts.CoreCmpOrd.cmp a a ⦃ o => o = .eq ⦄ := by
  apply WP.spec_mono (cmp_refines a a ha ha)
  intro o ho
  rw [ho, compareAddressKey_refl]

/-- `PartialOrd::partial_cmp` is reflexive: `a.partial_cmp(a) == Some(Equal)`. -/
theorem partial_cmp_refl (a : RustAddress) (ha : AddressFits a) :
    actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp a a ⦃ opt => opt = some .eq ⦄ := by
  apply WP.spec_mono (partial_cmp_refines a a ha ha)
  intro opt hopt
  rw [hopt, compareAddressKey_refl]

/-- `Ord::cmp` is antisymmetric under reversal (duality): `b.cmp(a) == a.cmp(b).reverse()`. -/
theorem cmp_swap (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b) (o : Ordering)
    (hab : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok o) :
    actor.address.Address.Insts.CoreCmpOrd.cmp b a ⦃ o' => o' = o.swap ⦄ := by
  have href := cmp_refines a b ha hb
  rw [hab, WP.spec_ok] at href
  apply WP.spec_mono (cmp_refines b a hb ha)
  intro o' ho'
  rw [ho', href, compareAddressKey_swap]

/-- `Ord::cmp` is antisymmetric: `a <= b` and `b <= a` imply `a = b`. -/
theorem cmp_antisymm (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b)
    (o₁ o₂ : Ordering)
    (h₁ : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok o₁)
    (h₂ : actor.address.Address.Insts.CoreCmpOrd.cmp b a = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) : a = b := by
  have href₁ := cmp_refines a b ha hb
  have href₂ := cmp_refines b a hb ha
  rw [h₁, WP.spec_ok] at href₁
  rw [h₂, WP.spec_ok] at href₂
  have hkey : Spec.compareAddressKey (addressKey a) (addressKey b) = .eq := by
    cases hk : Spec.compareAddressKey (addressKey a) (addressKey b)
    · have : o₂ = .gt := by rw [href₂, compareAddressKey_swap, hk]; rfl
      exact absurd this hle₂
    · rfl
    · exact absurd (href₁.trans hk) hle₁
  exact addressKey_injective ((compareAddressKey_eq_iff _ _).mp hkey)

/-- `Ord::cmp` is strictly transitive: `a < b` and `b < c` imply `a < c`. -/
theorem cmp_lt_trans (a b c : RustAddress)
    (ha : AddressFits a) (hb : AddressFits b) (hc : AddressFits c)
    (hab : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok .lt)
    (hbc : actor.address.Address.Insts.CoreCmpOrd.cmp b c = ok .lt) :
    actor.address.Address.Insts.CoreCmpOrd.cmp a c ⦃ o => o = .lt ⦄ := by
  have href₁ := cmp_refines a b ha hb
  have href₂ := cmp_refines b c hb hc
  rw [hab, WP.spec_ok] at href₁
  rw [hbc, WP.spec_ok] at href₂
  apply WP.spec_mono (cmp_refines a c ha hc)
  intro o ho
  rw [ho]
  exact compareAddressKey_lt_trans _ _ _ href₁.symm href₂.symm

/-- `Ord::cmp` is non-strictly transitive: `a <= b` and `b <= c` imply `a <= c`. -/
theorem cmp_le_trans (a b c : RustAddress)
    (ha : AddressFits a) (hb : AddressFits b) (hc : AddressFits c)
    (o₁ o₂ : Ordering)
    (hab : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok o₁)
    (hbc : actor.address.Address.Insts.CoreCmpOrd.cmp b c = ok o₂)
    (hle₁ : o₁ ≠ .gt) (hle₂ : o₂ ≠ .gt) :
    actor.address.Address.Insts.CoreCmpOrd.cmp a c ⦃ o₃ => o₃ ≠ .gt ⦄ := by
  have href₁ := cmp_refines a b ha hb
  have href₂ := cmp_refines b c hb hc
  rw [hab, WP.spec_ok] at href₁
  rw [hbc, WP.spec_ok] at href₂
  apply WP.spec_mono (cmp_refines a c ha hc)
  intro o₃ ho₃
  rw [ho₃]
  exact compareAddressKey_le_trans _ _ _ (href₁ ▸ hle₁) (href₂ ▸ hle₂)

/-- `Ord::cmp` is total: either `a <= b` or `b <= a`. -/
theorem cmp_total (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b) :
    actor.address.Address.Insts.CoreCmpOrd.cmp a b ⦃ o => o ≠ .gt ⦄ ∨
    actor.address.Address.Insts.CoreCmpOrd.cmp b a ⦃ o => o ≠ .gt ⦄ := by
  cases hk : Spec.compareAddressKey (addressKey a) (addressKey b)
  · left
    apply WP.spec_mono (cmp_refines a b ha hb)
    intro o ho
    rw [ho, hk]; decide
  · left
    apply WP.spec_mono (cmp_refines a b ha hb)
    intro o ho
    rw [ho, hk]; decide
  · right
    apply WP.spec_mono (cmp_refines b a hb ha)
    intro o ho
    rw [ho, compareAddressKey_swap, hk]; decide

/-- `PartialOrd::partial_cmp` always agrees with `Ord::cmp`. -/
theorem partial_cmp_coherent_with_cmp (a b : RustAddress) (o : Ordering)
    (h : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok o) :
    actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp a b = ok (some o) := by
  simp [actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp, h]

/-- `Ord::cmp` is coherent with `PartialEq::eq`: `a.cmp(b) == Equal ↔ a == b`. -/
theorem cmp_eq_iff_eq (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b) (o : Ordering)
    (h : actor.address.Address.Insts.CoreCmpOrd.cmp a b = ok o) :
    o = .eq ↔ actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a b = ok true := by
  have href := cmp_refines a b ha hb
  rw [h, WP.spec_ok] at href
  rw [eq_true_iff, href, compareAddressKey_eq_iff]
  exact ⟨addressKey_injective, congrArg addressKey⟩

/-- `PartialOrd::partial_cmp` is coherent with `PartialEq::eq`: `a.partial_cmp(b) == Some(Equal) ↔ a == b`. -/
theorem partial_cmp_eq_iff_eq (a b : RustAddress) (ha : AddressFits a) (hb : AddressFits b)
    (opt : Option Ordering)
    (h : actor.address.Address.Insts.CoreCmpPartialOrdAddress.partial_cmp a b = ok opt) :
    opt = some .eq ↔ actor.address.Address.Insts.CoreCmpPartialEqAddress.eq a b = ok true := by
  have href := partial_cmp_refines a b ha hb
  rw [h, WP.spec_ok] at href
  rw [eq_true_iff, href, Option.some.injEq, compareAddressKey_eq_iff]
  exact ⟨addressKey_injective, congrArg addressKey⟩

end Address.TraitLaws
