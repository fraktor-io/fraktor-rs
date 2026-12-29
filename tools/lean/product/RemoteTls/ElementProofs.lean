/-
Proofs about the head of an element in DER (`crates/remote/domain/src/tls/der_element.rs`) against `RemoteTls.Spec`.
Every theorem covers all inputs.

| source | theorem |
|---|---|
| X.690 (2021), 8.1.2, 8.1.3 and 10.1 | `der_element_read_iff`, `der_element_read_none_iff` |
-/
import RemoteTls.Funs
import RemoteTls.Proofs
import RemoteTls.Spec

open Aeneas Aeneas.Std Result
open fraktor_remote_domain

namespace RemoteTls.ElementProofs

open RemoteTls.Proofs (nats)

abbrev DerElement := tls.der_element.DerElement

/- Informal: one more digit multiplies the number by 256 and adds the digit. -/
theorem number_append (digits : List Nat) (digit : Nat) :
    Spec.number (digits ++ [digit]) = Spec.number digits * 256 + digit := by
  simp [Spec.number, List.foldl_append]

/- Informal: induction from the last digit; `n` digits below 256 spell a number below `256 ^ n`. -/
theorem number_lt (digits : List Nat) (small : ∀ digit ∈ digits, digit < 256) :
    Spec.number digits < 256 ^ digits.length := by
  induction digits using List.reverseRecOn with
  | nil => simp [Spec.number]
  | append_singleton init last ih =>
    have hinit := ih fun digit h => small digit (List.mem_append_left _ h)
    have hlast := small last (by simp)
    rw [number_append, List.length_append, List.length_singleton, Nat.pow_succ]
    calc Spec.number init * 256 + last < Spec.number init * 256 + 256 := Nat.add_lt_add_left hlast _
      _ = (Spec.number init + 1) * 256 := by rw [Nat.add_mul, Nat.one_mul]
      _ ≤ 256 ^ init.length * 256 := Nat.mul_le_mul_right _ hinit

/-- What the octets after the identifier octet and the first length octet `first` have to be. -/
def Tail (first : Nat) (rest : List Nat) (start stop : Nat) : Prop :=
  (first < 128 ∧ start = 2 ∧ stop = 2 + first ∧ first ≤ rest.length) ∨
    ∃ count, first = 128 + count ∧ count ≤ 4 ∧ count ≤ rest.length ∧ rest.head? ≠ some 0 ∧
      128 ≤ Spec.number (rest.take count) ∧ start = 2 + count ∧
      stop = start + Spec.number (rest.take count) ∧ Spec.number (rest.take count) ≤ rest.length - count

/- Informal: the first two octets decide which octets are the length, and the length decides the rest. -/
theorem element_cons_iff (tag0 first : Nat) (rest : List Nat) (tag start stop : Nat) :
    Spec.IsElement (tag0 :: first :: rest) tag start stop ↔
      tag = tag0 ∧ tag0 % 32 ≠ 31 ∧ Tail first rest start stop := by
  constructor
  · rintro ⟨octets, content, others, hbytes, htag, hlength, hstart, hstop⟩
    rcases hlength with ⟨hshort, rfl⟩ | ⟨hlong, digits, rfl, hcount, hhead, hnumber⟩
    · simp only [List.cons_append, List.nil_append, List.cons.injEq] at hbytes
      obtain ⟨rfl, rfl, rfl⟩ := hbytes
      refine ⟨rfl, htag, Or.inl ⟨hshort, by simpa using hstart, ?_, by simp⟩⟩
      rw [hstop, hstart]
      simp
    · simp only [List.cons_append, List.append_assoc, List.cons.injEq] at hbytes
      obtain ⟨rfl, rfl, rfl⟩ := hbytes
      have htake : (digits ++ (content ++ others)).take digits.length = digits := List.take_left
      refine ⟨rfl, htag, Or.inr ⟨digits.length, rfl, hcount, by simp, ?_, ?_, ?_, ?_, ?_⟩⟩
      · cases digits with
        | nil =>
          rw [← hnumber] at hlong
          exact absurd hlong (by decide)
        | cons digit more => simpa using hhead
      · rw [htake, hnumber]
        exact hlong
      · rw [hstart]
        simp only [List.length_cons]
        scalar_tac
      · rw [htake, hnumber]
        exact hstop
      · rw [htake, hnumber]
        simp
  · rintro ⟨rfl, htag, ⟨hshort, rfl, rfl, hfits⟩ | ⟨count, rfl, hcount, hin, hhead, hlong, rfl, rfl, hfits⟩⟩
    · have hlen : (rest.take first).length = first := by
        rw [List.length_take]
        exact Nat.min_eq_left hfits
      refine ⟨[first], rest.take first, rest.drop first, by simp, htag, Or.inl ?_, by simp, by rw [hlen]⟩
      rw [hlen]
      exact ⟨hshort, rfl⟩
    · have hdigits : (rest.take count).length = count := by
        rw [List.length_take]
        exact Nat.min_eq_left hin
      have hlen : ((rest.drop count).take (Spec.number (rest.take count))).length =
          Spec.number (rest.take count) := by
        rw [List.length_take, List.length_drop]
        exact Nat.min_eq_left hfits
      refine ⟨(128 + count) :: rest.take count, (rest.drop count).take (Spec.number (rest.take count)),
        (rest.drop count).drop (Spec.number (rest.take count)), ?_, htag, Or.inr ?_, ?_, by rw [hlen]⟩
      · simp only [List.cons_append, List.append_assoc, List.take_append_drop]
      · rw [hlen]
        refine ⟨hlong, rest.take count, by rw [hdigits], by rw [hdigits]; exact hcount, ?_, rfl⟩
        rw [List.head?_take]
        split
        · simp
        · exact hhead
      · rw [List.length_cons, hdigits]
        scalar_tac

/- Informal: an element takes at least the identifier octet and one length octet. -/
theorem element_two_octets (bytes : List Nat) (tag start stop : Nat) (h : Spec.IsElement bytes tag start stop) :
    ∃ tag0 first rest, bytes = tag0 :: first :: rest := by
  obtain ⟨octets, content, others, rfl, _, hlength, _, _⟩ := h
  rcases hlength with ⟨_, rfl⟩ | ⟨_, digits, rfl, _⟩
  · exact ⟨tag, content.length, content ++ others, rfl⟩
  · exact ⟨tag, 128 + digits.length, digits ++ content ++ others, rfl⟩

/- Informal: the bytes leave no choice, so there is at most one element at their start. -/
theorem element_unique (bytes : List Nat) (tag start stop tag' start' stop' : Nat)
    (h : Spec.IsElement bytes tag start stop) (h' : Spec.IsElement bytes tag' start' stop') :
    tag = tag' ∧ start = start' ∧ stop = stop' := by
  obtain ⟨tag0, first, rest, rfl⟩ := element_two_octets bytes tag start stop h
  rw [element_cons_iff] at h h'
  obtain ⟨rfl, _, tail⟩ := h
  obtain ⟨rfl, _, tail'⟩ := h'
  refine ⟨rfl, ?_⟩
  rcases tail with ⟨hs, rfl, rfl, _⟩ | ⟨count, rfl, _, _, _, _, rfl, rfl, _⟩ <;>
    rcases tail' with ⟨hs', rfl, rfl, _⟩ | ⟨count', hc, _, _, _, _, rfl, rfl, _⟩
  · exact ⟨rfl, rfl⟩
  · exact absurd hs (by scalar_tac)
  · exact absurd hs' (by scalar_tac)
  · obtain rfl : count = count' := Nat.add_left_cancel hc
    exact ⟨rfl, rfl⟩

/- Informal: induction on the digits left; `length` is the number of the digits before `index`, so it stays below
`256 ^ 4`. -/
theorem long_length_loop_spec (bytes : Slice U8) (count : Usize) (tag0 first : U8) (rest : List U8)
    (hbytes : bytes.val = tag0 :: first :: rest) (hcount : count.val ≤ 4) (hin : count.val ≤ rest.length) :
    ∀ (n : Nat) (index length : Usize), count.val - index.val = n → index.val ≤ count.val →
      length.val = Spec.number ((rest.map (·.val)).take index.val) →
      tls.der_element.DerElement.long_length_loop bytes count length index ⦃ r =>
        r.val = Spec.number ((rest.map (·.val)).take count.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index length hn hle hlength
    rw [tls.der_element.DerElement.long_length_loop]
    have hnot : ¬ (index < count) := by scalar_tac
    have hsame : index.val = count.val := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    rw [hlength, hsame]
  | succ m ih =>
    intro index length hn hle hlength
    rw [tls.der_element.DerElement.long_length_loop]
    have hlt : index < count := by scalar_tac
    have hat : index.val < rest.length := by scalar_tac
    simp only [hlt, ↓reduceIte]
    have hsmall : length.val < 256 ^ 3 := by
      rw [hlength]
      have hbelow := number_lt ((rest.map (·.val)).take index.val) (by
        intro digit h
        obtain ⟨byte, _, rfl⟩ := List.mem_map.mp (List.mem_of_mem_take h)
        scalar_tac)
      apply Nat.lt_of_lt_of_le hbelow
      apply Nat.pow_le_pow_right (by decide)
      rw [List.length_take]
      scalar_tac
    have hsmall : length.val < 16777216 := hsmall
    have hlen : bytes.length = rest.length + 2 := by simp [Slice.length, hbytes]
    step as ⟨ shifted, hshifted ⟩
    step as ⟨ place, hplace ⟩
    step as ⟨ digit, hdigit ⟩
    have hdigit' : digit = rest[index.val] := by
      have hplace' : place.val = index.val + 2 := by scalar_tac
      rw [hdigit]
      simp [hbytes, hplace']
    have hcast : (UScalar.cast .Usize digit).val = digit.val := by scalar_tac
    simp only [lift, bind_ok]
    step as ⟨ length1, hlength1 ⟩
    step as ⟨ index1, hindex1 ⟩
    apply ih index1 length1 (by scalar_tac) (by scalar_tac)
    have hmap : index.val < (rest.map (·.val)).length := by
      rw [List.length_map]
      exact hat
    rw [hindex1, List.take_succ_eq_append_getElem hmap, number_append, ← hlength, List.getElem_map, ← hdigit',
      hlength1, hcast, hshifted]

/-- The answer to `bytes`: the element at their start, or none when there is no such element. -/
def Reads (bytes : List Nat) (answer : Option DerElement) : Prop :=
  match answer with
  | some element => Spec.IsElement bytes element.tag.val element.start.val element.end.val
  | none => ∀ tag start stop, ¬ Spec.IsElement bytes tag start stop

/- Informal: 128 and more announces the long form, and the number of its digits. -/
theorem tail_long (count : Nat) (rest : List Nat) (start stop : Nat) (h : Tail (128 + count) rest start stop) :
    count ≤ 4 ∧ count ≤ rest.length ∧ rest.head? ≠ some 0 ∧ 128 ≤ Spec.number (rest.take count) ∧
      Spec.number (rest.take count) ≤ rest.length - count := by
  rcases h with ⟨h, _⟩ | ⟨count', hc, h4, hin, hhead, h128, _, _, hfits⟩
  · exact absurd h (Nat.not_lt.mpr (Nat.le_add_right _ _))
  · obtain rfl : count = count' := Nat.add_left_cancel hc
    exact ⟨h4, hin, hhead, h128, hfits⟩

/- Informal: without a way to go on there is no element. -/
theorem refused_long (tag count : Nat) (rest : List Nat)
    (h : ¬ ∃ start stop, Tail (128 + count) rest start stop) : Reads (tag :: (128 + count) :: rest) none := by
  intro tag' start stop element
  rw [element_cons_iff] at element
  exact h ⟨start, stop, element.2.2⟩

/- Informal: every branch of the code is one of the ways in which the octets can go on, or refuses them all. -/
theorem der_element_read_spec (bytes : Slice U8) :
    tls.der_element.DerElement.read bytes ⦃ r => Reads (nats bytes) r ⦄ := by
  unfold tls.der_element.DerElement.read
  by_cases hshort : bytes.length < 2
  · have hlt : Slice.len bytes < 2#usize := by scalar_tac
    simp only [hlt, ↓reduceIte, WP.spec_ok]
    intro tag start stop h
    obtain ⟨tag0, first, rest, hbytes⟩ := element_two_octets _ _ _ _ h
    have hlen := congrArg List.length hbytes
    simp only [nats, List.length_map, List.length_cons] at hlen
    scalar_tac
  have hlt : ¬ (Slice.len bytes < 2#usize) := by scalar_tac
  obtain ⟨tag0, first, rest, hbytes⟩ : ∃ tag0 first rest, bytes.val = tag0 :: first :: rest := by
    rcases h : bytes.val with _ | ⟨tag0, _ | ⟨first, rest⟩⟩
    · exact absurd (by simp [Slice.length, h]) hshort
    · exact absurd (by simp [Slice.length, h]) hshort
    · exact ⟨tag0, first, rest, rfl⟩
  have hlen : bytes.length = rest.length + 2 := by simp [Slice.length, hbytes]
  have hnats : nats bytes = tag0.val :: first.val :: rest.map (·.val) := by simp [nats, hbytes]
  have hrest : (rest.map (·.val)).length = rest.length := List.length_map _
  simp only [hlt, ↓reduceIte]
  rw [hnats]
  step as ⟨ tag, htag ⟩
  obtain rfl : tag = tag0 := by simpa [hbytes] using htag
  clear htag
  step as ⟨ form, hform ⟩
  by_cases hhigh : form = 31#u8
  · simp only [hhigh, ↓reduceIte, WP.spec_ok]
    intro tag' start stop h
    rw [element_cons_iff] at h
    exact h.2.1 (by scalar_tac)
  have hlow : tag.val % 32 ≠ 31 := by scalar_tac
  simp only [hhigh, ↓reduceIte]
  step as ⟨ octet, hoctet ⟩
  obtain rfl : octet = first := by simpa [hbytes] using hoctet
  clear hoctet
  by_cases hform128 : octet < 128#u8
  · have hcast : (UScalar.cast .Usize octet).val = octet.val := by scalar_tac
    simp only [hform128, ↓reduceIte, lift, bind_ok]
    step as ⟨ left, hleft ⟩
    by_cases hfew : left < UScalar.cast .Usize octet
    · simp only [hfew, ↓reduceIte, WP.spec_ok]
      intro tag' start stop h
      rw [element_cons_iff] at h
      rcases h.2.2 with ⟨_, _, _, hfits⟩ | ⟨count, hcount, _⟩
      · scalar_tac
      · scalar_tac
    · simp only [hfew, ↓reduceIte]
      step as ⟨ stop, hstop ⟩
      simp only [Reads]
      rw [element_cons_iff]
      exact ⟨rfl, hlow, Or.inl ⟨by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac⟩⟩
  simp only [hform128, ↓reduceIte]
  step as ⟨ announced, hannounced ⟩
  have hcast : (UScalar.cast .Usize announced).val = announced.val := by scalar_tac
  simp only [lift, bind_ok]
  generalize UScalar.cast .Usize announced = count at hcast ⊢
  have hoctet128 : octet.val = 128 + count.val := by scalar_tac
  clear hcast hannounced
  rw [hoctet128]
  -- The long form is the only one left, and its number of digits is known.
  by_cases hzero : count = 0#usize
  · rw [ite_eq_left hzero, WP.spec_ok]
    apply refused_long
    rintro ⟨start, stop, h⟩
    have h128 := (tail_long _ _ _ _ h).2.2.2.1
    rw [hzero] at h128
    exact absurd h128 (by simp [Spec.number])
  simp only [hzero, ↓reduceIte, tls.der_element.MAX_LENGTH_BYTES]
  by_cases hmany : count > 4#usize
  · simp only [hmany, ↓reduceIte, WP.spec_ok]
    apply refused_long
    rintro ⟨start, stop, h⟩
    have := (tail_long _ _ _ _ h).1
    scalar_tac
  simp only [hmany, ↓reduceIte]
  step as ⟨ left, hleft ⟩
  by_cases hfew : left < count
  · simp only [hfew, ↓reduceIte, WP.spec_ok]
    apply refused_long
    rintro ⟨start, stop, h⟩
    have := (tail_long _ _ _ _ h).2.1
    scalar_tac
  have hin : count.val ≤ rest.length := by scalar_tac
  simp only [hfew, ↓reduceIte]
  step as ⟨ digit, hdigit ⟩
  have hhead : (rest.map (·.val)).head? = some digit.val := by
    cases rest with
    | nil =>
      simp only [List.length_nil] at hin
      scalar_tac
    | cons one more => simp [hdigit, hbytes]
  by_cases hlead : digit = 0#u8
  · simp only [hlead, ↓reduceIte, WP.spec_ok]
    apply refused_long
    rintro ⟨start, stop, h⟩
    exact (tail_long _ _ _ _ h).2.2.1 (by rw [hhead, hlead]; rfl)
  simp only [hlead, ↓reduceIte, tls.der_element.DerElement.long_length]
  step with long_length_loop_spec bytes count tag octet rest hbytes (by scalar_tac) hin _ 0#usize 0#usize rfl
    (Nat.zero_le _) rfl as ⟨ length, hlength ⟩
  by_cases hbelow : length < 128#usize
  · simp only [hbelow, ↓reduceIte, WP.spec_ok]
    apply refused_long
    rintro ⟨start, stop, h⟩
    have := (tail_long _ _ _ _ h).2.2.2.1
    rw [← hlength] at this
    scalar_tac
  simp only [hbelow, ↓reduceIte]
  step as ⟨ start, hstart ⟩
  step as ⟨ room, hroom ⟩
  by_cases hfits : room < length
  · simp only [hfits, ↓reduceIte, WP.spec_ok]
    apply refused_long
    rintro ⟨start', stop', h⟩
    have := (tail_long _ _ _ _ h).2.2.2.2
    rw [← hlength] at this
    scalar_tac
  simp only [hfits, ↓reduceIte]
  step as ⟨ stop, hstop ⟩
  simp only [Reads]
  rw [element_cons_iff]
  refine ⟨rfl, hlow, Or.inr ⟨count.val, rfl, by scalar_tac, by rw [hrest]; exact hin, ?_, ?_, by scalar_tac, ?_, ?_⟩⟩
  · rw [hhead]
    intro h
    exact hlead (UScalar.eq_of_val_eq (Option.some.inj h))
  · rw [← hlength]
    scalar_tac
  · rw [← hlength]
    scalar_tac
  · rw [← hlength, hrest]
    scalar_tac

/- Informal: the element that is read is the one at the start of the bytes, and there is only one. -/
theorem der_element_read_iff (bytes : Slice U8) :
    tls.der_element.DerElement.read bytes ⦃ r =>
      ∀ element : DerElement, r = some element ↔
        Spec.IsElement (nats bytes) element.tag.val element.start.val element.end.val ⦄ := by
  apply WP.spec_mono (der_element_read_spec bytes)
  intro r hr element
  cases r with
  | none => exact ⟨fun h => (by cases h), fun h => absurd h (hr _ _ _)⟩
  | some other =>
    refine ⟨fun h => (by cases h; exact hr), fun h => ?_⟩
    obtain ⟨htag, hstart, hstop⟩ := element_unique _ _ _ _ _ _ _ hr h
    cases other
    cases element
    simp only [Option.some.injEq, tls.der_element.DerElement.mk.injEq]
    exact ⟨UScalar.eq_of_val_eq htag, UScalar.eq_of_val_eq hstart, UScalar.eq_of_val_eq hstop⟩

/- Informal: nothing is read exactly when no element is at the start of the bytes. -/
theorem der_element_read_none_iff (bytes : Slice U8) :
    tls.der_element.DerElement.read bytes ⦃ r =>
      r = none ↔ ∀ tag start stop, ¬ Spec.IsElement (nats bytes) tag start stop ⦄ := by
  apply WP.spec_mono (der_element_read_spec bytes)
  intro r hr
  cases r with
  | none => exact ⟨fun _ => hr, fun _ => rfl⟩
  | some element => exact ⟨fun h => (by cases h), fun h => absurd hr (h _ _ _)⟩

end RemoteTls.ElementProofs
