import WireConfig.Funs
import WireConfig.Spec

/- Config.equals in Apache Pekko v2.0.0 MiscMessageSerializerSpec.scala:127-128,195-205.
   The decision has no state transition. See Spec.lean for the wire format and numeric example. -/
open Aeneas Aeneas.Std Result
open fraktor_remote_domain.remote_deployment.wire_config_eq

namespace WireConfig.Proofs

variable {Root Bytes Err : Type} [DecidableEq Root] [DecidableEq Bytes]

private def structural (α : Type) [DecidableEq α] : core.cmp.PartialEq α α where
  eq x y := ok (decide (x = y))

private theorem borrowed_eq (x y : Root) :
    core.cmp.impls.PartialEqShared.eq (structural Root) x y = ok (decide (x = y)) := rfl

private theorem apply_encoder {α β : Type} (f : α → Result β) (x : α) :
    (BuiltinFn α β).call f x = f x := rfl

private def toRust : Except Err Bytes → core.result.Result Bytes Err
  | .ok bytes => .Ok bytes
  | .error e => .Err e

/-- Instantiate the extracted function with structural equality on roots and on byte
sequences. The encoder can return any bytes or error for each root. -/
def verdict (encode : Root → Except Err Bytes) (x y : Root) : Result Bool :=
  wire_config_eq (structural Root) (structural Bytes) (BuiltinFn Root _) x y
    (fun root => ok (toRust (encode root)))

variable (encode : Root → Except Err Bytes) (x y z : Root)

/- Equal roots have one key without inspecting the encoder. For distinct roots, split
   both results. Only two successful encodings can share a key. -/
theorem verdict_refines :
    verdict encode x y = ok (decide (Spec.key encode x = Spec.key encode y)) := by
  simp only [verdict, wire_config_eq, borrowed_eq, apply_encoder]
  by_cases same : x = y
  · simp [same]
  · cases hx : encode x <;> cases hy : encode y <;>
      simp [structural, toRust, Spec.key, same, hx, hy]
    split <;> simp [*]

/- Canonical encodings identify values independently of their spelling. -/
theorem encoded_iff {a b : Bytes} (hx : encode x = .ok a) (hy : encode y = .ok b) :
    verdict encode x y = ok true ↔ a = b := by
  simp [verdict_refines, Spec.key, hx, hy]

/- A failed encoding retains its root, even if both errors coincide. -/
theorem unencodable_iff {e : Err} (hx : encode x = .error e) :
    verdict encode x y = ok true ↔ x = y := by
  by_cases same : x = y
  · simp [verdict_refines, same]
  · cases hy : encode y <;> simp [verdict_refines, Spec.key, hx, hy, same]

/- Equality of keys gives all three laws, including mixed success and failure cases. -/
theorem reflexive : verdict encode x x = ok true := by
  simp [verdict_refines]

theorem symmetric : verdict encode x y = verdict encode y x := by
  simp [verdict_refines, eq_comm]

theorem transitive (hxy : verdict encode x y = ok true) (hyz : verdict encode y z = ok true) :
    verdict encode x z = ok true := by
  simp [verdict_refines] at hxy hyz ⊢
  exact hxy.trans hyz

end WireConfig.Proofs
