import RestartHistory.Funs
import SerializationVerdicts.DecompressionSpec

/-!
Refines `exceeds`, `counted`, `headerOutcome`, `trailerOutcome` and `enteredRest` in
`crates/actor/kernel/specs/interface/decompression_contract.qnt`, for every maximum, every number of bytes and
every slice.
-/

namespace SerializationVerdicts.DecompressionProofs

open Aeneas Aeneas.Std Result ControlFlow fraktor_actor_domain SerializationVerdicts.DecompressionSpec

abbrev RustBudget := serialization.decompression.decompression_budget.DecompressionBudget
abbrev rustNew := serialization.decompression.decompression_budget.DecompressionBudget.new
abbrev rustStep := serialization.decompression.decompression_budget.DecompressionBudget.step

/-- A budget counts up to `u64::MAX`, which is above every maximum. -/
def Counts (budget : RustBudget) (max : Std.I64) (total : Nat) : Prop :=
  budget.max = max ∧ budget.total.val = min total U64.max

theorem new_budget_counts_nothing (max : Std.I64) : rustNew max ⦃ budget => Counts budget max 0 ⦄ := by
  simp [rustNew, serialization.decompression.decompression_budget.DecompressionBudget.new, Counts]

private theorem saturating_add_val (a b : Std.U64) :
    (core.num.U64.saturating_add a b).val = min (a.val + b.val) U64.max := by
  simp only [core.num.U64.saturating_add, UScalar.saturating_add]
  change (BitVec.ofNat 64 (min (UScalar.max .U64) (a.val + b.val))).toNat = _
  rw [BitVec.toNat_ofNat, Nat.mod_eq_of_lt]
  · have h : UScalar.max .U64 = U64.max := by scalar_tac
    rw [h, Nat.min_comm]
  · exact Nat.lt_of_le_of_lt (Nat.min_le_left _ _) (by scalar_tac)

/-- A chunk is refused exactly when the bytes so far exceed the maximum. No number of bytes overflows. -/
theorem step_refines (budget : RustBudget) (max : Std.I64) (total : Nat) (n : Std.U64)
    (counts : Counts budget max total) :
    rustStep budget n ⦃ step =>
      match step with
      | .Exceeded => exceeds max.val (total + n.val)
      | .Continue left => ¬ exceeds max.val (total + n.val) ∧ Counts left max (total + n.val) ⦄ := by
  obtain ⟨rfl, htotal⟩ := counts
  have hsum : (core.num.U64.saturating_add budget.total n).val = min (total + n.val) U64.max := by
    rw [saturating_add_val, htotal]; scalar_tac
  unfold rustStep serialization.decompression.decompression_budget.DecompressionBudget.step
  simp only [lift, bind_ok]
  split
  · rename_i hmax
    have hcast : (IScalar.hcast UScalarTy.U64 budget.max).val = budget.max.val.toNat := by
      have h := IScalar.hcast_inBounds_spec .U64 budget.max (by scalar_tac)
      simp only [lift, WP.spec_ok] at h
      scalar_tac
    split
    · simp only [WP.spec_ok, exceeds]
      scalar_tac
    · simp only [WP.spec_ok, exceeds, Counts, true_and]
      scalar_tac
  · simp only [WP.spec_ok, exceeds, Counts, true_and]
    scalar_tac

/-- `gunzip` over the sizes of its chunks: the budget that is left, or nothing once a chunk was too large. -/
def rustCount (budget : RustBudget) : List Std.U64 → Result (Option RustBudget)
  | [] => ok (some budget)
  | n :: rest => do
    let verdict ← rustStep budget n
    match verdict with
    | .Exceeded => ok none
    | .Continue left => rustCount left rest

private theorem count_refines (max : Std.I64) (chunks : List Std.U64) :
    ∀ (budget : RustBudget) (total : Nat), Counts budget max total →
      rustCount budget chunks ⦃ left => left.isSome = (counted max.val total (chunks.map (·.val))).isSome ⦄ := by
  induction chunks with
  | nil => intro budget total _; simp [rustCount, counted]
  | cons n rest ih =>
    intro budget total counts
    unfold rustCount
    step with step_refines budget max total n counts as ⟨verdict, hverdict⟩
    cases verdict with
    | Exceeded =>
      dsimp only at hverdict ⊢
      simp [counted, hverdict]
    | Continue left =>
      dsimp only at hverdict ⊢
      refine WP.spec_mono (ih left _ hverdict.2) ?_
      intro result hresult
      simp [hresult, counted, hverdict.1]

private theorem counted_isSome (max : Int) (chunks : List Nat) :
    ∀ total, ¬ exceeds max total →
      ((counted max total chunks).isSome = true ↔ ¬ exceeds max (total + chunks.sum)) := by
  induction chunks with
  | nil => intro total h; simpa [counted] using h
  | cons n rest ih =>
    intro total _
    by_cases above : exceeds max (total + n)
    · have : exceeds max (total + (n + rest.sum)) := by
        unfold exceeds at above ⊢
        exact ⟨above.1, by scalar_tac⟩
      simp [counted, above, this]
    · simp only [counted, above, ↓reduceIte, List.sum_cons]
      rw [ih _ above, Nat.add_assoc]

/-- However the stream splits a payload, `gunzip` accepts it exactly when it has at most `max` bytes or `max` is
negative (`:69`). `chunks` has no bound, so its sum may be above `u64::MAX`. -/
theorem payload_accepted_iff_within_maximum (max : Std.I64) (chunks : List Std.U64) :
    (do let budget ← rustNew max; rustCount budget chunks) ⦃ left =>
      left.isSome = true ↔ max.val < 0 ∨ (((chunks.map (·.val)).sum : Nat) : Int) ≤ max.val ⦄ := by
  refine WP.spec_bind (new_budget_counts_nothing max) ?_
  intro budget counts
  refine WP.spec_mono (count_refines max chunks budget 0 counts) ?_
  intro left hleft
  rw [hleft, counted_isSome _ _ _ (by simp [exceeds]), Nat.zero_add]
  unfold exceeds
  scalar_tac

/-- Exactly the maximum fits, also a maximum of 0, and one byte more does not. -/
theorem maximum_is_the_last_that_fits (max : Std.I64) (h : 0 ≤ max.val) :
    ¬ exceeds max.val max.val.toNat ∧ exceeds max.val (max.val.toNat + 1) := by
  unfold exceeds
  scalar_tac

theorem bit_step_refines (register : Std.U32) :
    serialization.decompression.crc32.Crc32.bit_step register ⦃ v => v.val = crcBit register.val ⦄ := by
  unfold serialization.decompression.crc32.Crc32.bit_step crcBit
  have odd : register &&& 1#u32 = 1#u32 ↔ register.val % 2 = 1 := by
    have h : (register &&& 1#u32).val = register.val % 2 := by simp [Nat.and_one_is_mod]
    constructor
    · intro e; rw [e] at h; simpa using h.symm
    · intro e; apply UScalar.eq_of_val_eq; rw [h, e]; rfl
  simp only [lift, bind_ok, odd]
  split
  · step as ⟨half, hhalf⟩
    simp only [UScalar.val_xor, hhalf, serialization.decompression.crc32.POLYNOMIAL]
    rfl
  · step as ⟨half, hhalf⟩
    rw [hhalf]
    rfl

private theorem byte_step_loop_refines (value : Std.U32) :
    serialization.decompression.crc32.Crc32.byte_step_loop value 0#i32
      ⦃ v => v.val = crcBit^[8] value.val ⦄ := by
  unfold serialization.decompression.crc32.Crc32.byte_step_loop
  refine loop.spec_decr_nat (fun st : Std.U32 × Std.I32 => 8 - st.2.val.toNat)
    (fun st => 0 ≤ st.2.val ∧ st.2.val ≤ 8 ∧ st.1.val = crcBit^[st.2.val.toNat] value.val) _ _ _ ?_ ?_
  · rintro ⟨v, bit⟩ ⟨hlow, hhigh, hv⟩
    unfold serialization.decompression.crc32.Crc32.byte_step_loop.body
    dsimp only at hlow hhigh hv ⊢
    split
    · step with bit_step_refines as ⟨v1, hv1⟩
      step as ⟨bit1, hbit1⟩
      refine ⟨by scalar_tac, by scalar_tac, ?_, by scalar_tac⟩
      have next : bit1.val.toNat = bit.val.toNat + 1 := by scalar_tac
      rw [next, Function.iterate_succ_apply', ← hv, hv1]
    · have done : bit.val.toNat = 8 := by scalar_tac
      simp only [WP.spec_ok]
      rw [hv, done]
  · exact ⟨by simp, by simp, by simp⟩

theorem byte_step_refines (register : Std.U32) (byte : Std.U8) :
    serialization.decompression.crc32.Crc32.byte_step register byte
      ⦃ v => v.val = crcByte register.val byte.val ⦄ := by
  unfold serialization.decompression.crc32.Crc32.byte_step
  simp only [lift, bind_ok]
  refine WP.spec_mono (byte_step_loop_refines _) ?_
  intro v hv
  rw [hv]
  simp [crcByte]

/-- The bytes of a slice as numbers. -/
def bytesOf (slice : Slice Std.U8) : List Nat := slice.val.map (·.val)

@[simp] private theorem bytesOf_length (slice : Slice Std.U8) : (bytesOf slice).length = slice.length := by
  simp [bytesOf]

abbrev RustCrc := serialization.decompression.crc32.Crc32
abbrev rustUpdate := serialization.decompression.crc32.Crc32.update
abbrev rustValue := serialization.decompression.crc32.Crc32.value

/-- A checksum stands for the bytes that it has seen, in however many chunks. -/
def Seen (checksum : RustCrc) (bytes : List Nat) : Prop := checksum.register.val = crcRegister bytes

theorem empty_has_seen_nothing : Seen serialization.decompression.crc32.Crc32.EMPTY [] := by
  simp [Seen, crcRegister, serialization.decompression.crc32.Crc32.EMPTY,
    serialization.decompression.crc32.INITIAL_REGISTER]

private theorem bytesOf_drop (slice : Slice Std.U8) (index : Nat) (h : index < slice.length) :
    (bytesOf slice).drop index = slice.val[index].val :: (bytesOf slice).drop (index + 1) := by
  have h' : index < (bytesOf slice).length := by simpa using h
  rw [List.drop_eq_getElem_cons h']
  simp [bytesOf]

private theorem update_prefix_refines (checksum : RustCrc) (bytes : Slice Std.U8) (last : Std.Usize)
    (seen : List Nat) (before : Seen checksum seen) :
    serialization.decompression.crc32.Crc32.update_prefix checksum bytes last
      ⦃ after => Seen after (seen ++ (bytesOf bytes).take last.val) ⦄ := by
  unfold serialization.decompression.crc32.Crc32.update_prefix
    serialization.decompression.crc32.Crc32.update_prefix_loop
  refine WP.spec_bind (Pₘ := fun register => register.val =
    crcRegister (seen ++ (bytesOf bytes).take last.val)) ?_ ?_
  · refine loop.spec_decr_nat (fun st : Std.U32 × Std.Usize => bytes.length - st.2.val)
      (fun st => st.2.val ≤ last.val ∧ st.1.val = crcRegister (seen ++ (bytesOf bytes).take st.2.val)) _ _ _ ?_ ?_
    · rintro ⟨register, index⟩ ⟨hle, hregister⟩
      unfold serialization.decompression.crc32.Crc32.update_prefix_loop.body
      dsimp only at hle hregister ⊢
      split
      · split
        · step as ⟨byte, hbyte⟩
          step with byte_step_refines as ⟨register1, hregister1⟩
          step as ⟨index1, hindex1⟩
          refine ⟨by scalar_tac, ?_, by scalar_tac⟩
          have inside : index.val < (bytesOf bytes).length := by simp; scalar_tac
          rw [hindex1, List.take_add_one, List.getElem?_eq_getElem inside, hregister1, hregister]
          simp [crcRegister, List.foldl_append, hbyte, bytesOf]
        · simp only [WP.spec_ok]
          have : index.val = last.val := by scalar_tac
          rw [hregister, this]
      · simp only [WP.spec_ok]
        rw [hregister, List.take_of_length_le (by simp; scalar_tac), List.take_of_length_le (by simp; scalar_tac)]
    · exact ⟨by simp, by simpa [Seen] using before⟩
  · intro register hregister
    simpa [Seen] using hregister

/-- Chunk by chunk or all at once, the checksum is that of all bytes. -/
theorem update_refines (checksum : RustCrc) (bytes : Slice Std.U8) (seen : List Nat) (before : Seen checksum seen) :
    rustUpdate checksum bytes ⦃ after => Seen after (seen ++ bytesOf bytes) ⦄ := by
  unfold rustUpdate serialization.decompression.crc32.Crc32.update
  refine WP.spec_mono (update_prefix_refines checksum bytes (Slice.len bytes) seen before) ?_
  intro after h
  rwa [List.take_of_length_le (by simp)] at h

private theorem value_complements (checksum : RustCrc) :
    rustValue checksum ⦃ v => v.val = 0xFFFFFFFF - checksum.register.val ⦄ := by
  unfold rustValue serialization.decompression.crc32.Crc32.value
  simp only [WP.spec_ok]
  change (~~~checksum.register.bv).toNat = _
  rw [BitVec.toNat_not]
  rfl

theorem value_refines (checksum : RustCrc) (seen : List Nat) (before : Seen checksum seen) :
    rustValue checksum ⦃ v => v.val = crc32 seen ⦄ := by
  refine WP.spec_mono (value_complements checksum) ?_
  intro v hv
  rw [hv, before, crc32]

/-- The check value of CRC-32, that of the digits `123456789`. -/
theorem crc32_check_value : crc32 [0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39] = 0xCBF43926 := by
  decide +kernel

private theorem byte_cast_val (ty : UScalarTy) (byte : Std.U8) (wide : 255 ≤ UScalar.max ty) :
    (UScalar.cast ty byte).val = byte.val := by
  have h := UScalar.cast_inBounds_spec ty byte (by scalar_tac)
  simpa only [lift, WP.spec_ok] using h

private theorem four_bytes_refines (bytes : Slice Std.U8) (start : Std.Usize) (h : start.val + 4 ≤ bytes.length) :
    serialization.decompression.gzip_trailer.GzipTrailer.four_bytes bytes start
      ⦃ v => v.val = littleEndian (((bytesOf bytes).drop start.val).take 4) ⦄ := by
  rw [bytesOf_drop bytes start.val (by scalar_tac), bytesOf_drop bytes (start.val + 1) (by scalar_tac),
    bytesOf_drop bytes (start.val + 2) (by scalar_tac), bytesOf_drop bytes (start.val + 3) (by scalar_tac)]
  unfold serialization.decompression.gzip_trailer.GzipTrailer.four_bytes
  simp only [lift, bind_ok]
  have wide : ∀ byte : Std.U8, (UScalar.cast .U32 byte).val = byte.val :=
    fun byte => byte_cast_val .U32 byte (by scalar_tac)
  step*
  simp_all only [List.take_succ_cons, List.take_zero, littleEndian]
  scalar_tac

private theorem two_bytes_refines (bytes : Slice Std.U8) (start : Std.Usize) (h : start.val + 2 ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.two_bytes bytes start
      ⦃ v => v.val = littleEndian (((bytesOf bytes).drop start.val).take 2) ⦄ := by
  rw [bytesOf_drop bytes start.val (by scalar_tac), bytesOf_drop bytes (start.val + 1) (by scalar_tac)]
  unfold serialization.decompression.gzip_header.GzipHeader.two_bytes
  simp only [lift, bind_ok]
  have wide : ∀ byte : Std.U8, (UScalar.cast .U16 byte).val = byte.val :=
    fun byte => byte_cast_val .U16 byte (by scalar_tac)
  step*
  simp_all only [List.take_succ_cons, List.take_zero, littleEndian]
  scalar_tac

private theorem bne_iff_val {ty : UScalarTy} (a b : UScalar ty) : ((a != b) = true) ↔ a.val ≠ b.val := by
  simp [bne_iff_ne, UScalar.eq_equiv]

abbrev RustTrailer := serialization.decompression.gzip_trailer.GzipTrailer
abbrev rustTrailer := serialization.decompression.gzip_trailer.GzipTrailer.read

def absTrailer : RustTrailer → Trailer
  | .Valid => .valid
  | .Truncated => .truncated
  | .Mismatch => .mismatch

/-- For every slice, checksum and length, also one above `u32::MAX`. -/
theorem trailer_refines (bytes : Slice Std.U8) (checksum : RustCrc) (length : Std.U64) (seen : List Nat)
    (before : Seen checksum seen) :
    rustTrailer bytes checksum length
      ⦃ verdict => absTrailer verdict = trailer (bytesOf bytes) (crc32 seen) length.val ⦄ := by
  unfold rustTrailer serialization.decompression.gzip_trailer.GzipTrailer.read trailer
  rw [bytesOf_length]
  dsimp only
  split
  · have : bytes.length < 4 := by scalar_tac
    simp [this, absTrailer]
  · have crcThere : ¬ bytes.length < 4 := by scalar_tac
    simp only [crcThere, ↓reduceIte]
    step with four_bytes_refines bytes 0#usize (by scalar_tac) as ⟨crc, hcrc⟩
    step with value_refines checksum seen before as ⟨value, hvalue⟩
    have hcrc : crc.val = littleEndian ((bytesOf bytes).take 4) := by simpa using hcrc
    rw [← hcrc, ← hvalue]
    split
    · rename_i differ
      simp [absTrailer, (bne_iff_val _ _).1 differ]
    · rename_i same
      have same : crc.val = value.val := by simpa [bne_iff_val] using same
      simp only [same, ne_eq, not_true_eq_false, ↓reduceIte]
      split
      · have : bytes.length < 8 := by
          simp only [serialization.decompression.gzip_trailer.GzipTrailer.LENGTH] at *; scalar_tac
        simp [this, absTrailer]
      · have sizeThere : ¬ bytes.length < 8 := by
          simp only [serialization.decompression.gzip_trailer.GzipTrailer.LENGTH] at *; scalar_tac
        simp only [sizeThere, ↓reduceIte, lift, bind_ok]
        step with four_bytes_refines bytes 4#usize (by scalar_tac) as ⟨size, hsize⟩
        have hsize : size.val = littleEndian (((bytesOf bytes).drop 4).take 4) := by simpa using hsize
        have hlength : (UScalar.cast .U32 length).val = length.val % 2 ^ 32 := by
          simp [UScalar.cast_val_eq]
        rw [← hsize, ← hlength]
        split
        · rename_i differ
          have differ := (bne_iff_val _ _).1 differ
          simp only [absTrailer, differ, not_false_eq_true, ↓reduceIte, WP.spec_ok]
        · rename_i same
          have same : size.val = (UScalar.cast .U32 length).val := by simpa [bne_iff_val] using same
          simp [absTrailer, same]

/-- What the kernel's position `next` in `bytes` says of what is left of them. -/
def Left (bytes : Slice Std.U8) (next : Option Std.Usize) (rest : Option (List Nat)) : Prop :=
  match next with
  | none => rest = none
  | some index => index.val ≤ bytes.length ∧ rest = some ((bytesOf bytes).drop index.val)

private theorem after_extra_refines (bytes : Slice Std.U8) (present : Bool) (h : 10 ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.after_extra bytes present
      ⦃ next => Left bytes next (afterExtra present ((bytesOf bytes).drop 10)) ⦄ := by
  unfold serialization.decompression.gzip_header.GzipHeader.after_extra afterExtra
  simp only [serialization.decompression.gzip_header.FIXED_LENGTH]
  split
  · step as ⟨left, hleft⟩
    split
    · have : bytes.length < 12 := by scalar_tac
      simp only [WP.spec_ok, Left]
      split
      · rename_i heq
        have := congrArg List.length heq
        simp at this; scalar_tac
      · rfl
    · step as ⟨start, hstart⟩
      step with two_bytes_refines bytes 10#usize (by scalar_tac) as ⟨size, hsize⟩
      have hcast : (UScalar.cast .Usize size).val = size.val := by
        have h := UScalar.cast_inBounds_spec .Usize size (by scalar_tac)
        simpa only [lift, WP.spec_ok] using h
      simp only [lift, bind_ok]
      step as ⟨room, hroom⟩
      rw [bytesOf_drop bytes 10 (by scalar_tac), bytesOf_drop bytes 11 (by scalar_tac)]
      rw [bytesOf_drop bytes 10 (by scalar_tac), bytesOf_drop bytes 11 (by scalar_tac)] at hsize
      simp only [List.take_succ_cons, List.take_zero] at hsize
      simp only [← hsize]
      split
      · have : ((bytesOf bytes).drop 12).length < size.val := by simp; scalar_tac
        simp only [Left, this, ↓reduceIte, WP.spec_ok]
      · have : ¬ ((bytesOf bytes).drop 12).length < size.val := by simp; scalar_tac
        step as ⟨last, hlast⟩
        simp only [Left, this, ↓reduceIte, List.drop_drop]
        refine ⟨by scalar_tac, ?_⟩
        congr 2
        scalar_tac
  · simp only [WP.spec_ok, Left]
    exact ⟨by scalar_tac, rfl⟩

private theorem after_text_loop_refines (bytes : Slice Std.U8) (start : Std.Usize) (h : start.val ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.after_text_loop bytes start
      ⦃ index => index.val ≤ bytes.length ∧
        ((bytesOf bytes).drop start.val).dropWhile (· ≠ 0) = (bytesOf bytes).drop index.val ⦄ := by
  unfold serialization.decompression.gzip_header.GzipHeader.after_text_loop
  refine loop.spec_decr_nat (fun index : Std.Usize => bytes.length - index.val)
    (fun index => index.val ≤ bytes.length ∧ ((bytesOf bytes).drop start.val).dropWhile (· ≠ 0) =
      ((bytesOf bytes).drop index.val).dropWhile (· ≠ 0)) _ _ _ ?_ ?_
  · rintro index ⟨hle, hsame⟩
    unfold serialization.decompression.gzip_header.GzipHeader.after_text_loop.body
    dsimp only
    split
    · step as ⟨byte, hbyte⟩
      have hdrop := bytesOf_drop bytes index.val (by scalar_tac)
      split
      · rename_i text
        have text : byte.val ≠ 0 := by simpa using (bne_iff_val _ _).1 text
        step as ⟨index1, hindex1⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hsame, hdrop, hindex1, List.dropWhile_cons_of_pos (by simpa [← hbyte] using text)]
      · rename_i ends
        have ends : byte.val = 0 := by simpa [bne_iff_val] using ends
        simp only [WP.spec_ok]
        refine ⟨hle, ?_⟩
        rw [hsame, hdrop, List.dropWhile_cons_of_neg (by simpa [← hbyte] using ends)]
    · simp only [WP.spec_ok]
      refine ⟨hle, ?_⟩
      rw [hsame, List.drop_eq_nil_of_le (by simp; scalar_tac), List.dropWhile_nil]
  · exact ⟨h, rfl⟩

private theorem after_text_refines (bytes : Slice Std.U8) (start : Std.Usize) (present : Bool)
    (h : start.val ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.after_text bytes start present
      ⦃ next => Left bytes next (afterText present ((bytesOf bytes).drop start.val)) ⦄ := by
  unfold serialization.decompression.gzip_header.GzipHeader.after_text afterText
  split
  · step with after_text_loop_refines bytes start h as ⟨index, hle, hindex⟩
    simp only [hindex]
    split
    · step as ⟨index1, hindex1⟩
      rw [bytesOf_drop bytes index.val (by scalar_tac)]
      simp only [Left, hindex1]
      exact ⟨by scalar_tac, trivial⟩
    · rw [List.drop_eq_nil_of_le (by simp; scalar_tac)]
      simp [Left]
  · simp only [WP.spec_ok, Left]
    exact ⟨h, trivial⟩

abbrev RustHeader := serialization.decompression.gzip_header.GzipHeader
abbrev rustHeader := serialization.decompression.gzip_header.GzipHeader.read
abbrev rustFollowing := serialization.decompression.gzip_header.GzipHeader.read_following

def absHeader : RustHeader → Header
  | .Complete length => .complete length.val
  | .Truncated => .truncated
  | .NotGzip => .notGzip
  | .UnsupportedMethod => .unsupportedMethod
  | .ChecksumMismatch => .checksumMismatch

private theorem read_checksum_refines (bytes : Slice Std.U8) (last : Std.Usize) (present : Bool)
    (h : last.val ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.read_checksum bytes last present
      ⦃ verdict => absHeader verdict = headerEnd present (bytesOf bytes) ((bytesOf bytes).drop last.val) ⦄ := by
  have hread : (bytesOf bytes).length - ((bytesOf bytes).drop last.val).length = last.val := by simp; scalar_tac
  unfold serialization.decompression.gzip_header.GzipHeader.read_checksum headerEnd
  simp only [hread]
  split
  · step as ⟨left, hleft⟩
    split
    · simp only [WP.spec_ok, absHeader]
      split
      · rename_i heq
        have := congrArg List.length heq
        simp at this; scalar_tac
      · rfl
    · step with two_bytes_refines bytes last (by scalar_tac) as ⟨stated, hstated⟩
      step with update_prefix_refines _ bytes last [] empty_has_seen_nothing as ⟨checksum, hchecksum⟩
      step with value_refines checksum _ hchecksum as ⟨value, hvalue⟩
      have hcast : (UScalar.cast .U16 value).val = value.val % 2 ^ 16 := by simp [UScalar.cast_val_eq]
      rw [bytesOf_drop bytes last.val (by scalar_tac), bytesOf_drop bytes (last.val + 1) (by scalar_tac)]
      rw [bytesOf_drop bytes last.val (by scalar_tac), bytesOf_drop bytes (last.val + 1) (by scalar_tac)] at hstated
      simp only [List.take_succ_cons, List.take_zero] at hstated
      simp only [lift, bind_ok, ← hstated, UScalar.eq_equiv, hcast, hvalue, List.nil_append]
      split
      · step as ⟨length, hlength⟩
        simp [absHeader, hlength]
      · simp [absHeader]
  · simp [absHeader]

private theorem flag_refines (flags bit : Std.U8) (index : Nat) (h : bit.val = 2 ^ index) :
    (flags &&& bit != 0#u8) = flags.val.testBit index := by
  rw [Bool.eq_iff_iff, bne_iff_val]
  simp [h, Nat.and_two_pow]

private theorem header_of_two (rest : List Nat) (id1 id2 : Nat) :
    header (id1 :: id2 :: rest) =
      if id1 = 0x1F ∧ id2 = 0x8B then
        match rest with
        | [] => .truncated
        | method :: fixed =>
          if method = 8 then
            match fixed with
            | flags :: _ :: _ :: _ :: _ :: _ :: _ :: optional =>
              match ((afterExtra (flags.testBit 2) optional).bind (afterText (flags.testBit 3))).bind
                  (afterText (flags.testBit 4)) with
              | some last => headerEnd (flags.testBit 1) (id1 :: id2 :: rest) last
              | none => .truncated
            | _ => .truncated
          else .unsupportedMethod
      else .notGzip := by
  rfl

private theorem optional_fields_refine (bytes : Slice Std.U8) (flags : Std.U8) (h : 10 ≤ bytes.length) :
    serialization.decompression.gzip_header.GzipHeader.read_optional_fields bytes flags
      ⦃ verdict => absHeader verdict =
        match ((afterExtra (flags.val.testBit 2) ((bytesOf bytes).drop 10)).bind
            (afterText (flags.val.testBit 3))).bind (afterText (flags.val.testBit 4)) with
        | some rest => headerEnd (flags.val.testBit 1) (bytesOf bytes) rest
        | none => .truncated ⦄ := by
  unfold serialization.decompression.gzip_header.GzipHeader.read_optional_fields
  simp only [lift, bind_ok,
    flag_refines flags serialization.decompression.gzip_header.FEXTRA 2
      (by simp [serialization.decompression.gzip_header.FEXTRA]),
    flag_refines flags serialization.decompression.gzip_header.FNAME 3
      (by simp [serialization.decompression.gzip_header.FNAME]),
    flag_refines flags serialization.decompression.gzip_header.FCOMMENT 4
      (by simp [serialization.decompression.gzip_header.FCOMMENT]),
    flag_refines flags serialization.decompression.gzip_header.FHCRC 1
      (by simp [serialization.decompression.gzip_header.FHCRC])]
  step with after_extra_refines bytes _ h as ⟨extra, hextra⟩
  cases extra with
  | none => simp only [Left] at hextra; simp [hextra, absHeader]
  | some extra =>
    obtain ⟨hle, hrest⟩ := hextra
    simp only [hrest, Option.bind_some]
    step with after_text_refines bytes extra _ hle as ⟨text, htext⟩
    cases text with
    | none => simp only [Left] at htext; simp [htext, absHeader]
    | some text =>
      obtain ⟨hle, hrest⟩ := htext
      simp only [hrest, Option.bind_some]
      step with after_text_refines bytes text _ hle as ⟨comment, hcomment⟩
      cases comment with
      | none => simp only [Left] at hcomment; simp [hcomment, absHeader]
      | some comment =>
        obtain ⟨hle, hrest⟩ := hcomment
        simp only [hrest]
        exact read_checksum_refines bytes comment _ hle

/-- For every slice: too short, with a wrong magic number or method, with any flags, and with any optional
fields, cut or whole. -/
theorem header_refines (bytes : Slice Std.U8) :
    rustHeader bytes ⦃ verdict => absHeader verdict = header (bytesOf bytes) ⦄ := by
  unfold rustHeader serialization.decompression.gzip_header.GzipHeader.read
  dsimp only
  split
  · simp only [WP.spec_ok, absHeader]
    unfold header
    split
    · rename_i heq
      have := congrArg List.length heq
      simp at this; scalar_tac
    · rfl
  · step as ⟨id1, hid1⟩
    have h0 := bytesOf_drop bytes 0 (by scalar_tac)
    have h1 := bytesOf_drop bytes 1 (by scalar_tac)
    have hlist : bytesOf bytes = id1.val :: (bytes.val[1]'(by scalar_tac)).val :: (bytesOf bytes).drop 2 := by
      rw [← h1, hid1]; simpa using h0
    rw [hlist, header_of_two, ← hlist]
    clear hlist h0 h1
    split
    · rename_i wrong
      have wrong : id1.val ≠ 0x1F := by
        simpa [serialization.decompression.gzip_header.ID1] using (bne_iff_val _ _).1 wrong
      simp [wrong, absHeader]
    · rename_i right1
      have right1 : id1.val = 0x1F := by
        simpa [bne_iff_val, serialization.decompression.gzip_header.ID1] using right1
      step as ⟨id2, hid2⟩
      replace hid2 : bytes.val[1]'(by scalar_tac) = id2 := by simpa using hid2.symm
      rw [hid2]
      split
      · rename_i wrong
        have wrong : id2.val ≠ 0x8B := by
          simpa [serialization.decompression.gzip_header.ID2] using (bne_iff_val _ _).1 wrong
        simp [wrong, absHeader]
      · rename_i right2
        have right2 : id2.val = 0x8B := by
          simpa [bne_iff_val, serialization.decompression.gzip_header.ID2] using right2
        simp only [right1, right2, and_self, ↓reduceIte]
        split
        · rw [List.drop_eq_nil_of_le (by simp; scalar_tac)]
          simp [absHeader]
        · step as ⟨method, hmethod⟩
          have h2 := bytesOf_drop bytes 2 (by scalar_tac)
          replace hmethod : bytes.val[2]'(by scalar_tac) = method := by simpa using hmethod.symm
          rw [h2, hmethod]
          dsimp only
          split
          · rename_i wrong
            have wrong : method.val ≠ 8 := by
              simpa [serialization.decompression.gzip_header.DEFLATE] using (bne_iff_val _ _).1 wrong
            simp [wrong, absHeader]
          · rename_i deflate
            have deflate : method.val = 8 := by
              simpa [bne_iff_val, serialization.decompression.gzip_header.DEFLATE] using deflate
            simp only [deflate, ↓reduceIte]
            split
            · rename_i short
              have short : bytes.length < 10 := by
                simp only [serialization.decompression.gzip_header.FIXED_LENGTH] at short; scalar_tac
              simp only [WP.spec_ok, absHeader]
              split
              · rename_i heq
                have := congrArg List.length heq
                simp at this; scalar_tac
              · rfl
            · rename_i long
              have long : 10 ≤ bytes.length := by
                simp only [serialization.decompression.gzip_header.FIXED_LENGTH] at long; scalar_tac
              step as ⟨flags, hflags⟩
              replace hflags : bytes.val[3]'(by scalar_tac) = flags := by simpa using hflags.symm
              rw [bytesOf_drop bytes 3 (by scalar_tac), bytesOf_drop bytes 4 (by scalar_tac),
                bytesOf_drop bytes 5 (by scalar_tac), bytesOf_drop bytes 6 (by scalar_tac),
                bytesOf_drop bytes 7 (by scalar_tac), bytesOf_drop bytes 8 (by scalar_tac),
                bytesOf_drop bytes 9 (by scalar_tac), hflags]
              exact optional_fields_refine bytes flags long

/-- Bytes behind a member continue its payload exactly when they begin another one. -/
theorem following_refines (bytes : Slice Std.U8) :
    rustFollowing bytes ⦃ length => length.map (·.val) = following (bytesOf bytes) ⦄ := by
  unfold rustFollowing serialization.decompression.gzip_header.GzipHeader.read_following following
  simp only [serialization.decompression.gzip_header.FRAME_LENGTH, bytesOf_length]
  split
  · have : bytes.length ≤ 18 := by scalar_tac
    simp [this]
  · have : ¬ bytes.length ≤ 18 := by scalar_tac
    simp only [this, ↓reduceIte]
    step with header_refines bytes as ⟨verdict, hverdict⟩
    rw [← hverdict]
    cases verdict <;> simp [absHeader]

/-- A valid trailer has all of its 8 bytes, with both numbers right. -/
theorem trailer_valid_iff (bytes : List Nat) (checksum length : Nat) :
    trailer bytes checksum length = .valid ↔
      8 ≤ bytes.length ∧ littleEndian (bytes.take 4) = checksum ∧
        littleEndian ((bytes.drop 4).take 4) = length % 2 ^ 32 := by
  unfold trailer
  split
  · simp; scalar_tac
  · split
    · rename_i h; simp only [reduceCtorEq, false_iff]; exact fun valid => h valid.2.1
    · split
      · simp; scalar_tac
      · split
        · rename_i h; simp only [reduceCtorEq, false_iff]; exact fun valid => h valid.2.2
        · simp_all

private theorem after_extra_shrinks (present : Bool) (rest left : List Nat)
    (h : afterExtra present rest = some left) : left.length ≤ rest.length := by
  unfold afterExtra at h
  split at h
  · split at h
    · split at h
      · simp at h
      · simp only [Option.some.injEq] at h
        subst h
        simp only [List.length_drop, List.length_cons]
        scalar_tac
    · simp at h
  · simp only [Option.some.injEq] at h
    simp [h]

private theorem after_text_shrinks (present : Bool) (rest left : List Nat)
    (h : afterText present rest = some left) : left.length ≤ rest.length := by
  unfold afterText at h
  split at h
  · split at h
    · rename_i heq
      simp only [Option.some.injEq] at h
      subst h
      have := (List.dropWhile_sublist (fun x : Nat => decide (x ≠ 0)) (l := rest)).length_le
      rw [heq] at this
      simp only [List.length_cons] at this
      scalar_tac
    · simp at h
  · simp only [Option.some.injEq] at h
    simp [h]

/-- The deflate data begin behind the 10 fixed bytes and inside the slice, whatever the fields claim. -/
theorem complete_header_fits (bytes : List Nat) (length : Nat) (h : header bytes = .complete length) :
    10 ≤ length ∧ length ≤ bytes.length := by
  unfold header at h
  split at h
  · split at h
    · split at h
      · simp at h
      · split at h
        · split at h
          · split at h
            · rename_i hrest
              obtain ⟨text, htext, hcomment⟩ := Option.bind_eq_some_iff.1 hrest
              obtain ⟨extra, hextra, hname⟩ := Option.bind_eq_some_iff.1 htext
              have h1 := after_extra_shrinks _ _ _ hextra
              have h2 := after_text_shrinks _ _ _ hname
              have h3 := after_text_shrinks _ _ _ hcomment
              unfold headerEnd at h
              dsimp only at h
              split at h
              · split at h
                · split at h
                  · simp only [Header.complete.injEq] at h
                    simp only [List.length_cons] at *
                    scalar_tac
                  · simp at h
                · simp at h
              · simp only [Header.complete.injEq] at h
                simp only [List.length_cons] at *
                scalar_tac
            · simp at h
          · simp at h
        · simp at h
    · simp at h
  · simp at h

end SerializationVerdicts.DecompressionProofs
