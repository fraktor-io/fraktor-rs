-- SPDX-License-Identifier: Apache-2.0
module
public import Aeneas
public import WorkflowsPolicy.Types
@[expose] public section
open Aeneas Aeneas.Std Result

/-- The model follows Rust's public `str::as_bytes` and `PartialEq<str>` documentation:
`https://doc.rust-lang.org/std/primitive.str.html#method.as_bytes` and
`https://doc.rust-lang.org/std/primitive.str.html#impl-PartialEq-for-str`. -/
def Str.Insts.CoreCmpPartialEqStr.eq (left right : Str) : Result Bool :=
  ok (decide (left.val = right.val))
