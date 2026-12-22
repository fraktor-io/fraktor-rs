-- SPDX-License-Identifier: Apache-2.0
module
public import Aeneas
public import WorkflowsPolicy.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-- Rust `str` equality compares the UTF-8 bytes of both operands. -/
def Str.Insts.CoreCmpPartialEqStr.eq (left right : Str) : Result Bool :=
  ok (decide (left.val = right.val))

/-- Run the predicate in input order, stopping after the first match. The returned count
includes the matching element so the iterator can advance past it. -/
def WorkflowsPolicy.sliceAny {T F : Type _} (pred : core.ops.function.FnMut F T Bool)
    (f : F) : List T → Result (Bool × Nat)
  | [] => ok (false, 0)
  | item :: rest =>
    Aeneas.Std.bind (pred.call_mut f item) fun (matched, next) =>
      if matched then ok (true, 1)
      else
        Aeneas.Std.bind (WorkflowsPolicy.sliceAny pred next rest) fun (found, consumed) =>
          ok (found, consumed + 1)

def core.slice.iter.Iter.Insts.CoreIterTraitsIteratorIteratorSharedAT.any
    {T F : Type _} (pred : core.ops.function.FnMut F T Bool)
    (iter : core.slice.iter.Iter T) (f : F) : Result (Bool × core.slice.iter.Iter T) := do
  let (found, consumed) ← WorkflowsPolicy.sliceAny pred f (iter.slice.val.drop iter.i)
  ok (found, { iter with i := iter.i + consumed })
