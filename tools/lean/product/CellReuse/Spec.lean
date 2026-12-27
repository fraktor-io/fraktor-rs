/-
Which elements a connection keeps a cell for, translated from
`crates/stream/kernel/specs/impl/connection_cell_impl.qnt` (#101):

| `.qnt` | here |
|---|---|
| `isReused` | `IsReused` |

Pekko v2.0.0 has no counterpart. Its connection holds a reference to an element that the stage has
allocated: `stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:117-127`.
-/

namespace CellReuse.Spec

/-- `isReused`: an element of `bytes` bytes needs memory, and no more than 64 bytes of it. -/
def IsReused (bytes : Nat) : Prop :=
  0 < bytes ∧ bytes ≤ 64

end CellReuse.Spec
