import Aeneas

/-!
`crates/actor/domain/specs/interface/manifest_info_contract.qnt`, generalized
to any list of entries. A key is an artifact name. A version denotes its
position in the parsed version order, independent of its spelling.
-/
namespace ManifestInfo.Spec

variable {K V : Type}

/-- `related` retains manifest order, including when the dependency list repeats a key. -/
def Related [DecidableEq K] (deps : List K) (entries : List (K × V)) :=
  entries.filter fun e => decide (e.1 ∈ deps)

/-- The `Same` branch of `invariant`, including a manifest with no related entries. -/
def Uniform (entries : List (K × V)) : Prop :=
  ∀ x ∈ entries, ∀ y ∈ entries, x.2 = y.2

/-- The reported version occurs and bounds every related version. -/
def Highest [LE V] (entries : List (K × V)) (top : V) : Prop :=
  (∃ e ∈ entries, e.2 = top) ∧ ∀ e ∈ entries, e.2 ≤ top

/-- The `Mixed` branch of `invariant` lists exactly the strictly older artifacts. -/
def Updates [LinearOrder V] (entries : List (K × V)) (top : V) :=
  (entries.filter fun e => decide (e.2 < top)).map Prod.fst

end ManifestInfo.Spec
