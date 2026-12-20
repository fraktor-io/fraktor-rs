-- SPDX-License-Identifier: Apache-2.0
module
public import Aeneas
public import ActorSystemName.Types
@[expose] public section
open Aeneas Aeneas.Std Result

def core.str.Str.as_bytes (s : Str) : Result (Slice Std.U8) := ok s

def alloc.string.String.Insts.CoreConvertFromShared0Str.from (s : Str) : Result String :=
  let bytes := ByteArray.mk (s.val.map (fun b => UInt8.ofNat b.val)).toArray
  match String.fromUTF8? bytes with
  | some s => ok s
  | none => fail .panic
