module
public import Aeneas
public import Std.Net.Addr
public import RestartHistory.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-! Models of the `core` items `request_permission` calls, written from the Rust documentation.
The `Duration` items are in `CoreTime.lean`, shared with `RoundUp`. -/

/-- `PartialEq for Option<T>`: two `None`s are equal, two `Some`s compare their values. -/
def core.option.Option.Insts.CoreCmpPartialEqOption.eq {T : Type _}
    (cmpPartialEqInst : core.cmp.PartialEq T T) : Option T → Option T → Result Bool
  | none, none => ok true
  | some x, some y => cmpPartialEqInst.eq x y
  | _, _ => ok false

/-! Standard library operations needed by the extracted Address. String values
use Lean's UTF-8 strings. The iterator stores the remaining UTF-16 units. -/

def alloc.string.String.as_str (s : String) : Result Str :=
  let bytes := s.toByteArray.toList.map (fun b => UScalar.ofNatCore b.toNat b.toNat_lt : UInt8 → U8)
  if h : bytes.length ≤ Usize.max then ok (Slice.from bytes h) else fail .panic

def alloc.string.String.Insts.CoreOpsDerefDerefStr.deref (s : String) : Result Str :=
  alloc.string.String.as_str s

def alloc.string.String.Insts.CoreConvertFromShared0Str.from (s : Str) : Result String :=
  let bytes := ByteArray.mk (s.val.map (fun b => UInt8.ofNat b.val)).toArray
  match String.fromUTF8? bytes with
  | some s => ok s
  | none => fail .panic

def core.str.Str.as_bytes (s : Str) : Result (Slice U8) := ok s

def utf16Unit (value : Nat) : U16 :=
  UScalar.ofNatCore (value % 65536) (Nat.mod_lt _ (by decide))

/-- UTF-16 units for one Unicode scalar. The second branch emits a surrogate pair. -/
def utf16UnitsOfChar (c : Char) : List U16 :=
  let cp := c.val.toNat
  if cp < 65536 then [utf16Unit cp]
  else
    let offset := cp - 65536
    [utf16Unit (55296 + offset / 1024), utf16Unit (56320 + offset % 1024)]

def core.str.Str.encode_utf16 (s : Str) : Result core.str.iter.EncodeUtf16 := do
  let text ← alloc.string.String.Insts.CoreConvertFromShared0Str.from s
  ok (text.toList.flatMap utf16UnitsOfChar)

def core.str.iter.EncodeUtf16.Insts.CoreIterTraitsIteratorIteratorU16.next :
    core.str.iter.EncodeUtf16 → Result (Option U16 × core.str.iter.EncodeUtf16)
  | [] => ok (none, [])
  | unit :: units => ok (some unit, units)

def core.option.Option.as_deref {T Target : Type _} (deref : core.ops.deref.Deref T Target) :
    Option T → Result (Option Target)
  | none => ok none
  | some x => do
    let y ← deref.deref x
    ok (some y)

def core.option.Option.Insts.CoreCmpOrd.cmp {T : Type _} (ord : core.cmp.Ord T) :
    Option T → Option T → Result Ordering
  | none, none => ok .eq
  | none, some _ => ok .lt
  | some _, none => ok .gt
  | some x, some y => ord.cmp x y

def core.option.Option.filter {T P : Type _}
    (pred : core.ops.function.FnOnce P T Bool) (value : Option T) (f : P) : Result (Option T) :=
  match value with
  | none => ok none
  | some x => do
    let keep ← pred.call_once f x
    ok (if keep then some x else none)

def core.option.Option.Insts.CoreCloneClone.clone {T : Type _} (inst : core.clone.Clone T) :
    Option T → Result (Option T)
  | none => ok none
  | some x => do
    let y ← inst.clone x
    ok (some y)

def alloc.string.String.Insts.CoreCloneClone.clone (s : String) : Result String := ok s

def alloc.string.String.Insts.CoreCmpPartialEqString.eq (a b : String) : Result Bool := ok (a == b)

/-- `String::is_empty`: whether the string has a length of zero. -/
def alloc.string.String.is_empty (s : String) : Result Bool := ok (s == "")

def Shared0T.Insts.CoreFmtDisplay.fmt {T : Type _} (inst : core.fmt.Display T)
    (value : T) (fmt : core.fmt.Formatter) :
    Result (core.result.Result Unit core.fmt.Error × core.fmt.Formatter) :=
  inst.fmt value fmt

def Str.Insts.CoreFmtDisplay.fmt (s : Str) (fmt : core.fmt.Formatter) :
    Result (core.result.Result Unit core.fmt.Error × core.fmt.Formatter) :=
  core.fmt.Formatter.write_str fmt s

/-- Debug output follows Aeneas's abstract formatter, which does not retain printed text. -/
def alloc.string.String.Insts.CoreFmtDebug.fmt (_ : String) (fmt : core.fmt.Formatter) :
    Result (core.result.Result Unit core.fmt.Error × core.fmt.Formatter) :=
  ok (.Ok (), fmt)

def core.option.Option.Insts.CoreFmtDebug.fmt {T : Type _} (_ : core.fmt.Debug T)
    (_ : Option T) (fmt : core.fmt.Formatter) :
    Result (core.result.Result Unit core.fmt.Error × core.fmt.Formatter) :=
  ok (.Ok (), fmt)

/- Hashing is an external standard-library operation. The proof targets below
do not depend on it. The Rust replay checks equal values produce equal hashes. -/
opaque I32.Insts.CoreHashHash.hash {H : Type _} (_ : core.hash.Hasher H) (_ : I32) (_ : H) : Result H
opaque Isize.Insts.CoreHashHash.hash {H : Type _} (_ : core.hash.Hasher H) (_ : Isize) (_ : H) : Result H
opaque U16.Insts.CoreHashHash.hash {H : Type _} (_ : core.hash.Hasher H) (_ : U16) (_ : H) : Result H
opaque core.option.Option.Insts.CoreHashHash.hash {T H : Type _} (_ : core.hash.Hash T)
    (_ : core.hash.Hasher H) (_ : Option T) (_ : H) : Result H
opaque alloc.string.String.Insts.CoreHashHash.hash {H : Type _} (_ : core.hash.Hasher H)
    (_ : String) (_ : H) : Result H

/- The numeric DNS parser scans UTF-8 bytes and splits the input only at scalar boundaries. -/
def core.str.Str.len (text : Str) : Result Usize := ok text.len

def core.str.Str.is_empty (text : Str) : Result Bool := core.slice.Slice.is_empty text

def core.str.Str.is_char_boundary (text : Str) (index : Usize) : Result Bool :=
  match text.val[index.val]? with
  | some byte => ok (byte.val < 128 || byte.val ≥ 192)
  | none => ok (index.val == text.val.length)

def core.str.Str.split_at (text : Str) (index : Usize) : Result (Str × Str) := do
  let boundary ← core.str.Str.is_char_boundary text index
  if boundary then core.slice.Slice.split_at text index else fail .panic

def Str.Insts.CoreCmpPartialEqStr.eq (a b : Str) : Result Bool := ok (a.val == b.val)

def U32.Insts.CoreConvertFromChar.from (c : Char) : Result U32 :=
  ok (UScalar.ofNatCore c.val.toNat c.val.toNat_lt)

def P.Insts.CoreOpsFunctionFnOnceTupleCharU32.call_once (f : Char → Result U32) (c : Char) :
    Result U32 := f c

def core.num.U8.is_ascii_digit (b : U8) : Result Bool := ok (48 ≤ b.val && b.val ≤ 57)

def core.num.U8.is_ascii_hexdigit (b : U8) : Result Bool := do
  let digit ← core.num.U8.is_ascii_digit b
  ok (digit || (65 ≤ b.val && b.val ≤ 70) || (97 ≤ b.val && b.val ≤ 102))

def core.result.Result.ok {T E : Type _} : core.result.Result T E → Result (Option T)
  | .Ok value => Aeneas.Std.Result.ok (some value)
  | .Err _ => Aeneas.Std.Result.ok none

def core.num.unsignedDecimal (text : Str) : Result (Option Nat) := do
  let s ← alloc.string.String.Insts.CoreConvertFromShared0Str.from text
  ok (s.dropPrefix "+").toNat?

def U16.Insts.CoreStrTraitsFromStrParseIntError.from_str (text : Str) :
    Result (core.result.Result U16 core.num.error.ParseIntError) := do
  let value ← core.num.unsignedDecimal text
  match value with
  | some n => if h : n < 2^16 then ok (.Ok (UScalar.ofNatCore n h)) else ok (.Err ())
  | none => ok (.Err ())

def U32.Insts.CoreStrTraitsFromStrParseIntError.from_str (text : Str) :
    Result (core.result.Result U32 core.num.error.ParseIntError) := do
  let value ← core.num.unsignedDecimal text
  match value with
  | some n => if h : n < 2^32 then ok (.Ok (UScalar.ofNatCore n h)) else ok (.Err ())
  | none => ok (.Err ())

def core.net.networkBytes (word : UInt16) : List U8 :=
  let high := (word >>> 8).toUInt8
  let low := word.toUInt8
  [UScalar.ofNatCore high.toNat high.toNat_lt, UScalar.ofNatCore low.toNat low.toNat_lt]

def core.net.ip_addr.Ipv6Addr.Insts.CoreStrTraitsFromStrAddrParseError.from_str (text : Str) :
    Result (core.result.Result core.net.ip_addr.Ipv6Addr core.net.parser.AddrParseError) := do
  let s ← alloc.string.String.Insts.CoreConvertFromShared0Str.from text
  match Std.Net.IPv6Addr.ofString s with
  | none => ok (.Err ())
  | some addr =>
    let bytes := addr.segments.toList.flatMap core.net.networkBytes
    ok (.Ok (Array.make 16#usize bytes (by simp [bytes, core.net.networkBytes, List.length_flatMap])))

def core.net.ip_addr.Ipv6Addr.octets (addr : core.net.ip_addr.Ipv6Addr) :
    Result (Array U8 16#usize) := ok addr

def core.net.ip_addr.Ipv4Addr.octets (addr : core.net.ip_addr.Ipv4Addr) :
    Result (Array U8 4#usize) := ok addr

def core.net.ip_addr.Ipv6Addr.to_ipv4_mapped (addr : core.net.ip_addr.Ipv6Addr) :
    Result (Option core.net.ip_addr.Ipv4Addr) :=
  if addr.val.take 12 == List.replicate 10 0#u8 ++ [255#u8, 255#u8] then
    ok (some (Array.make 4#usize (addr.val.drop 12) (by simp)))
  else ok none
