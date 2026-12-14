module
public meta import HeavyQueueGuard
public import Aeneas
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
