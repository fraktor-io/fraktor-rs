import HeavyQueueGuard

/-
Translation of tools/quint-shards-domain/specs/quint_shards.qnt (#2620). Specs are list
indices and a split gives the shard (0..6) of each spec.
-/
namespace QuintShards.Spec

/-- `checksAll`: a registration, planner file or workflow change checks every spec. -/
def checksAll (registry workflow : Bool) : Bool := registry || workflow

/-- `agrees`: both decided alike about checking every spec and made the same split. -/
def agrees (plannedEvery : Bool) (planned : List Nat) (mineEvery : Bool) (mine : List Nat) : Prop :=
  plannedEvery = mineEvery ∧ planned = mine

/-- Some selected spec is in shard `s`. -/
def holdsSelected (split : List Nat) (selected : List Bool) (s : Nat) : Bool :=
  (List.zip split selected).any fun entry => entry.2 && entry.1 == s

/-- `emptyShards` as seven flags: none when every spec is selected, else the shards without a selected spec. -/
def emptyShards (split : List Nat) (selected : List Bool) : List Bool :=
  if selected.all id then [false, false, false, false, false, false, false]
  else (List.range 7).map fun s => !holdsSelected split selected s

end QuintShards.Spec
