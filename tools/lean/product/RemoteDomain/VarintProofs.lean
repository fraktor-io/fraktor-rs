/-
Round trips of the Protobuf wire format that every remote serializer writes with
(`fraktor_remote_kernel_domain::envelope_header`). The codecs have no state between two calls. The
statements come from the arithmetic of the format: a varint holds a number in groups of seven bits, least
significant first, and all bytes but the last have the high bit set; a key is
`field_number * 8 + wire_type`. Apache Pekko v2.0.0 reaches the format through the messages of
`remote/src/main/protobuf/ArteryControlFormats.proto:18-91`.

| Theorem | Quint spec | Quint operator |
|---|---|---|
| `varint_encode_spec`, `varint_decode_spec`, `varint_encode_decode_round_trip` | none | `remote_envelope_contract.qnt` keeps the value of a varint opaque |
| `proto_key_new_iff`, `proto_key_raw_spec`, `proto_key_new_decode_round_trip` | `remote_envelope_contract.qnt` | `lengthDelimited`, `varint` (wire keys) |
-/
import RemoteDomain.Types
import RemoteDomain.Funs

open Aeneas Aeneas.Std Result
open fraktor_remote_kernel_domain

namespace RemoteDomain.VarintProofs

abbrev Varint.encode := envelope_header.varint.Varint.encode
abbrev Varint.decode := envelope_header.varint.Varint.decode

/-- `byte 0`, ..., `byte (width - 1)` are the shortest varint of `value`. -/
structure IsVarint (value width : Nat) (byte : Nat → Nat) : Prop where
  widthPos : 1 ≤ width
  widthMax : width ≤ 10
  more : ∀ i, i + 1 < width → byte i = value / 128 ^ i % 128 + 128
  last : byte (width - 1) = value / 128 ^ (width - 1)
  lastSmall : value / 128 ^ (width - 1) < 128
  shortest : width = 1 ∨ 128 ^ (width - 1) ≤ value

theorem read_set_same (bytes : List U8) (i : Nat) (byte : U8) (h : i < bytes.length) :
    (bytes.set i byte)[i]! = byte := by
  simp [h]

theorem read_set_other (bytes : List U8) (i j : Nat) (byte : U8) (h : i ≠ j) :
    (bytes.set i byte)[j]! = bytes[j]! := by
  simp [h]

/- Informal: after `width` bytes, `rest` is the number without its `width` low groups, and the bytes
written so far are those groups. Nine groups leave one bit of a 64-bit number, so the loop always ends
with a rest that fits the last byte. -/
theorem varint_encode_loop_spec (value : U64) :
    ∀ (n : Nat) (out : Array U8 10#usize) (rest : U64) (width : Usize),
      9 - width.val = n → width.val ≤ 9 → rest.val = value.val / 128 ^ width.val →
      (∀ i, i < width.val → (out.val[i]!).val = value.val / 128 ^ i % 128 + 128) →
      (width.val = 0 ∨ 128 ^ width.val ≤ value.val) →
      envelope_header.varint.Varint.encode_loop out rest width ⦃ out' rest' width' =>
        width'.val ≤ 9 ∧ rest'.val = value.val / 128 ^ width'.val ∧ rest'.val < 128 ∧
        (∀ i, i < width'.val → (out'.val[i]!).val = value.val / 128 ^ i % 128 + 128) ∧
        (width'.val = 0 ∨ 128 ^ width'.val ≤ value.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro out rest width hn hw hrest hout hmin
    have h9 : width.val = 9 := by scalar_tac
    have hsmall : rest.val < 128 := by
      have hv : value.val < 2 ^ 64 := by scalar_tac
      rw [hrest, h9]
      exact Nat.div_lt_of_lt_mul (Nat.lt_of_lt_of_le hv (by decide))
    rw [envelope_header.varint.Varint.encode_loop]
    have hnot : ¬ (rest ≥ 128#u64) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨ hw, hrest, hsmall, hout, hmin ⟩
  | succ k ih =>
    intro out rest width hn hw hrest hout hmin
    rw [envelope_header.varint.Varint.encode_loop]
    split
    · rename_i hge
      simp only [envelope_header.varint.Varint.MAX_WIDTH]
      step as ⟨ nine, hnine ⟩
      have hlt : width < nine := by scalar_tac
      simp only [hlt, ↓reduceIte]
      step as ⟨ low, hlow ⟩
      step as ⟨ lowByte, hlowByte ⟩
      have hlb : lowByte.val = rest.val % 128 := by
        rw [hlowByte, UScalar.cast_val_eq, hlow]
        exact Nat.mod_eq_of_lt (by simp; scalar_tac)
      step as ⟨ byte, hbyte ⟩
      step as ⟨ out1, hout1 ⟩
      step as ⟨ rest1, hrest1 ⟩
      step as ⟨ width1, hwidth1 ⟩
      apply ih
      · scalar_tac
      · scalar_tac
      · rw [hrest1, hrest, hwidth1, Nat.pow_succ, Nat.div_div_eq_div_mul]
      · intro i hi
        rw [hout1]
        by_cases heq : i = width.val
        · subst heq
          have hlen : width.val < out.val.length := by simp; scalar_tac
          simp only [Array.set_val_eq, read_set_same _ _ _ hlen]
          rw [hbyte, hlb, hrest]
        · have hne : width.val ≠ i := fun h => heq h.symm
          simp only [Array.set_val_eq, read_set_other _ _ _ _ hne]
          exact hout i (by scalar_tac)
      · right
        rw [hwidth1, Nat.pow_succ]
        have h128 : 128 ≤ value.val / 128 ^ width.val := by rw [← hrest]; scalar_tac
        have := (Nat.le_div_iff_mul_le (by positivity)).mp h128
        rwa [Nat.mul_comm]
    · rename_i hlt
      simp only [WP.spec_ok]
      exact ⟨ hw, hrest, by scalar_tac, hout, hmin ⟩

/- Informal: the bytes written are the shortest varint of the number, whatever the buffer held before. -/
theorem varint_encode_spec (value : U64) (out : Array U8 10#usize) :
    Varint.encode value out ⦃ width out' =>
      IsVarint value.val width.val (fun i => (out'.val[i]!).val) ⦄ := by
  unfold Varint.encode envelope_header.varint.Varint.encode
  step with varint_encode_loop_spec value 9 out value 0#usize (by simp) (by simp) (by simp)
    (by intro i hi; simp at hi) (by simp) as ⟨ out1, rest, width, hw, hrest, hsmall, hout, hmin ⟩
  step as ⟨ last, hlast ⟩
  have hl : last.val = rest.val := by
    rw [hlast, UScalar.cast_val_eq]
    exact Nat.mod_eq_of_lt (by simp; scalar_tac)
  step as ⟨ out2, hout2 ⟩
  step as ⟨ total, htotal ⟩
  have hprev : total.val - 1 = width.val := by scalar_tac
  have hlen : width.val < out1.val.length := by simp; scalar_tac
  refine ⟨ by scalar_tac, by scalar_tac, ?_, ?_, ?_, ?_ ⟩
  · intro i hi
    have hne : width.val ≠ i := by scalar_tac
    simp only [hout2, Array.set_val_eq, read_set_other _ _ _ _ hne]
    exact hout i (by scalar_tac)
  · simp only [hprev, hout2, Array.set_val_eq, read_set_same _ _ _ hlen]
    rw [hl, hrest]
  · rw [hprev, ← hrest]
    exact hsmall
  · rw [hprev]
    rcases hmin with h | h
    · left; scalar_tac
    · right; exact h

/- Informal: seven more bits above `k` groups that are already in place are added without a carry. -/
theorem or_shifted_group (low group k : Nat) (h : low < 128 ^ k) :
    low ||| group <<< (7 * k) = low + 128 ^ k * group := by
  have hp : 128 ^ k = 2 ^ (7 * k) := by rw [Nat.pow_mul]
  rw [hp] at h ⊢
  rw [Nat.shiftLeft_eq, Nat.or_comm, Nat.mul_comm group, ← Nat.two_pow_add_eq_or_of_lt h, Nat.add_comm]

/- Informal: after `width` bytes, the value read so far is the number modulo `128 ^ width`. Each byte that
has the high bit adds the next group, and the last byte adds all that is left. -/
theorem varint_decode_loop_spec (bytes : Slice U8) (number total start : Nat) (hnumber : number < 2 ^ 64)
    (hbytes : IsVarint number total (fun i => (bytes.val[start + i]!).val))
    (hin : start + total ≤ bytes.length) :
    ∀ (n : Nat) (value : U64) (shift : U32) (index width : Usize),
      total - width.val = n → width.val < total → shift.val = 7 * width.val →
      index.val = start + width.val → value.val = number % 128 ^ width.val →
      envelope_header.varint.Varint.decode_loop bytes value shift index width ⦃ r =>
        ∃ read, r = some read ∧ read.value.val = number ∧ read.next.val = start + total ⦄ := by
  obtain ⟨ hpos, hmax, hmore, hlast, hsmall, _ ⟩ := hbytes
  intro n
  induction n with
  | zero => intro value shift index width hn hw; scalar_tac
  | succ k ih =>
    intro value shift index width hn hw hshift hindex hvalue
    rw [envelope_header.varint.Varint.decode_loop]
    have hlt : width < envelope_header.varint.Varint.MAX_WIDTH := by
      simp [envelope_header.varint.Varint.MAX_WIDTH]
      scalar_tac
    have hinside : ¬ (index ≥ Slice.len bytes) := by scalar_tac
    simp only [hlt, hinside, ↓reduceIte]
    step as ⟨ byte, hbyte ⟩
    have hb : byte.val = (bytes.val[start + width.val]!).val := by
      have hidx : index.val < bytes.val.length := by scalar_tac
      rw [hbyte, ← hindex, getElem!_pos bytes.val index.val hidx]
    step as ⟨ low, hlow ⟩
    step as ⟨ group, hgroup ⟩
    have hg : group.val = byte.val % 128 := by
      rw [hgroup, UScalar.cast_val_eq, hlow]
      exact Nat.mod_eq_of_lt (by simp; scalar_tac)
    step as ⟨ shifted, hshifted ⟩
    step as ⟨ value1, hvalue1 ⟩
    step as ⟨ shift1, hshift1 ⟩
    step as ⟨ index1, hindex1 ⟩
    step as ⟨ width1, hwidth1 ⟩
    have hdigit : group.val = number / 128 ^ width.val % 128 := by
      rw [hg, hb]
      by_cases hend : width.val + 1 < total
      · have := hmore width.val hend
        rw [this, Nat.add_mod_right, Nat.mod_mod]
      · have hwl : total - 1 = width.val := by scalar_tac
        simp only [hwl] at hlast hsmall
        rw [hlast]
    have hnext : number % 128 ^ (width.val + 1) = value.val + 128 ^ width.val * group.val := by
      rw [Nat.mod_pow_succ, hvalue, hdigit]
    have hread : value1.val = number % 128 ^ (width.val + 1) := by
      have hlow128 : value.val < 128 ^ width.val := by rw [hvalue]; exact Nat.mod_lt _ (by positivity)
      have hfits : group.val <<< shift.val < 2 ^ 64 := by
        have hle : 128 ^ width.val * group.val ≤ number % 128 ^ (width.val + 1) := by
          rw [hnext]; exact Nat.le_add_left _ _
        rw [Nat.shiftLeft_eq, hshift, Nat.pow_mul, Nat.mul_comm]
        exact Nat.lt_of_le_of_lt (Nat.le_trans hle (Nat.mod_le _ _)) hnumber
      have hs : shifted.val = group.val <<< (7 * width.val) := by
        rw [hshifted, ← hshift]
        exact Nat.mod_eq_of_lt (by scalar_tac)
      rw [hvalue1, UScalar.val_or, hs, or_shifted_group _ _ _ hlow128, hnext]
    split
    · rename_i hend
      have hbs : byte.val < 128 := by scalar_tac
      have hwl : total - 1 = width.val := by
        by_contra hne
        have := hmore width.val (by scalar_tac)
        rw [← hb] at this
        scalar_tac
      simp only [WP.spec_ok]
      refine ⟨ _, rfl, ?_, ?_ ⟩
      · simp only [hread]
        apply Nat.mod_eq_of_lt
        rw [hwl] at hsmall
        rw [Nat.pow_succ]
        exact (Nat.div_lt_iff_lt_mul (by positivity)).mp hsmall |>.trans_eq (Nat.mul_comm _ _)
      · simp only
        scalar_tac
    · rename_i hge
      have hwl : width.val + 1 < total := by
        by_contra hne
        have hw1 : total - 1 = width.val := by scalar_tac
        simp only [hw1] at hlast hsmall
        rw [← hb] at hlast
        scalar_tac
      apply ih
      · scalar_tac
      · scalar_tac
      · scalar_tac
      · scalar_tac
      · rw [hread, hwidth1]

/- Informal: the varint of a number is read as that number wherever it stands in the input, and reading
goes on after its last byte. -/
theorem varint_decode_spec (bytes : Slice U8) (start : Usize) (number total : Nat) (hnumber : number < 2 ^ 64)
    (hbytes : IsVarint number total (fun i => (bytes.val[start.val + i]!).val))
    (hin : start.val + total ≤ bytes.length) :
    Varint.decode bytes start ⦃ r =>
      ∃ read, r = some read ∧ read.value.val = number ∧ read.next.val = start.val + total ⦄ := by
  unfold Varint.decode envelope_header.varint.Varint.decode
  exact varint_decode_loop_spec bytes number total start.val hnumber hbytes hin total 0#u64 0#u32 start 0#usize
    (by simp) (show 0 < total from hbytes.widthPos) (by simp) (by simp) (by simp [Nat.mod_one])

/- Informal: every 64-bit number is read back from the bytes written for it. -/
theorem varint_encode_decode_round_trip (value : U64) (out : Array U8 10#usize) :
    Varint.encode value out ⦃ width out' =>
      1 ≤ width.val ∧ width.val ≤ 10 ∧
        Varint.decode out'.to_slice 0#usize ⦃ r => r = some { value := value, next := width } ⦄ ⦄ := by
  apply WP.spec_mono (varint_encode_spec value out)
  rintro ⟨ width, out' ⟩ h
  refine ⟨ h.widthPos, h.widthMax, ?_ ⟩
  apply WP.spec_mono (varint_decode_spec out'.to_slice 0#usize value.val width.val (by scalar_tac)
    (by simpa using h) (by have := h.widthMax; simp; scalar_tac))
  rintro r ⟨ ⟨ v, next ⟩, hr, hv, hn ⟩
  rw [hr]
  simp only at hv hn
  rw [UScalar.eq_of_val_eq hv, UScalar.eq_of_val_eq (show next.val = width.val by simpa using hn)]

/-! ### Keys -/

abbrev ProtoKey := envelope_header.proto_key.ProtoKey
abbrev WireType := envelope_header.wire_type.WireType

/-- The three low bits of a key for each wire type. -/
def wireTypeNumber : WireType → Nat
  | .Varint => 0
  | .Fixed64 => 1
  | .LengthDelimited => 2
  | .StartGroup => 3
  | .EndGroup => 4
  | .Fixed32 => 5

/- Informal: a key exists exactly for the field numbers `1` to `2^29 - 1`, and keeps what it is made of. -/
theorem proto_key_new_iff (field : U32) (wire_type : WireType) :
    envelope_header.proto_key.ProtoKey.new field wire_type ⦃ o =>
      ∀ k, o = some k ↔ (1 ≤ field.val ∧ field.val ≤ 2 ^ 29 - 1) ∧ k = { field := field, wire_type := wire_type } ⦄ := by
  unfold envelope_header.proto_key.ProtoKey.new
  split
  · simp_all
  · split
    · simp only [WP.spec_ok]
      intro k
      simp [envelope_header.proto_key.ProtoKey.MAX_FIELD] at *
      scalar_tac
    · simp only [WP.spec_ok]
      intro k
      have hf : 1 ≤ field.val ∧ field.val ≤ 2 ^ 29 - 1 := by
        simp [envelope_header.proto_key.ProtoKey.MAX_FIELD] at *
        scalar_tac
      simp only [Option.some.injEq, hf, and_self, true_and]
      exact eq_comm

/- Informal: a key is written as eight times its field number plus the number of its wire type. -/
theorem proto_key_raw_spec (k : ProtoKey) :
    envelope_header.proto_key.ProtoKey.raw k ⦃ raw =>
      raw.val = k.field.val * 8 + wireTypeNumber k.wire_type ⦄ := by
  unfold envelope_header.proto_key.ProtoKey.raw
  rcases k with ⟨ field, wire_type ⟩
  cases wire_type <;> simp only [envelope_header.wire_type.WireType.bits, wireTypeNumber, bind_ok] <;> step*

theorem key_split (field number : Nat) (h : number ≤ 5) :
    (field * 8 + number) / 8 = field ∧ (field * 8 + number) % 8 = number := by
  constructor <;> scalar_tac

/- Informal: every key that can be made is read back from the number written for it. -/
theorem proto_key_new_decode_round_trip (field : U32) (wire_type : WireType)
    (h : 1 ≤ field.val ∧ field.val ≤ 2 ^ 29 - 1) :
    envelope_header.proto_key.ProtoKey.new field wire_type ⦃ o => ∃ k, o = some k ∧
      envelope_header.proto_key.ProtoKey.raw k ⦃ raw =>
        envelope_header.proto_key.ProtoKey.decode raw ⦃ back => back = some k ⦄ ⦄ ⦄ := by
  apply WP.spec_mono (proto_key_new_iff field wire_type)
  intro o ho
  refine ⟨ _, (ho _).mpr ⟨ h, rfl ⟩, ?_ ⟩
  apply WP.spec_mono (proto_key_raw_spec _)
  intro raw hraw
  simp only at hraw
  have hw : wireTypeNumber wire_type ≤ 5 := by cases wire_type <;> simp [wireTypeNumber]
  unfold envelope_header.proto_key.ProtoKey.decode
  have hf : 1 ≤ field.val ∧ field.val ≤ 536870911 := h
  have hsmall : raw.val < 4294967296 := by scalar_tac
  step as ⟨ low, hlow ⟩
  have hl : low.val = raw.val := by
    rw [hlow, UScalar.cast_val_eq]
    exact Nat.mod_eq_of_lt hsmall
  clear hlow h
  step as ⟨ number, hnumber ⟩
  obtain ⟨ hdiv, hmod ⟩ := key_split field.val _ hw
  have hn : number = field := UScalar.eq_of_val_eq (by rw [hnumber, hl, hraw, hdiv])
  have hne : ¬ (number = 0#u32) := by
    intro hzero
    rw [← hn, hzero] at hf
    exact absurd hf.1 (by decide)
  simp only [hne, ↓reduceIte]
  step as ⟨ bits, hbits ⟩
  have hbv : bits.val = wireTypeNumber wire_type := by rw [hbits, hraw, hmod]
  have hread : envelope_header.wire_type.WireType.from_bits bits = ok (some wire_type) := by
    cases wire_type <;> simp only [wireTypeNumber] at hbv
    · rw [show bits = 0#u64 from UScalar.eq_of_val_eq hbv]; rfl
    · rw [show bits = 1#u64 from UScalar.eq_of_val_eq hbv]; rfl
    · rw [show bits = 2#u64 from UScalar.eq_of_val_eq hbv]; rfl
    · rw [show bits = 3#u64 from UScalar.eq_of_val_eq hbv]; rfl
    · rw [show bits = 4#u64 from UScalar.eq_of_val_eq hbv]; rfl
    · rw [show bits = 5#u64 from UScalar.eq_of_val_eq hbv]; rfl
  rw [hread]
  simp [hn]

end RemoteDomain.VarintProofs
