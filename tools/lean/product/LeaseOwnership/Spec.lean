/-! Who may acquire a lease and whose release frees it, translated from
`crates/coordination/domain/specs/impl/coordination_lease_example_impl.qnt` and its contract
`crates/coordination/domain/specs/boundary/coordination_lease_example_rules.qnt` (#3382).

| Quint | here |
|---|---|
| `Holder`: `Nobody`, or an owner | `Option Owner` |
| `acquired`: the holder after an acquire | `acquired` |
| `released`: the holder after a release | `released` |

The model has two owners. Here `Owner` is any type whose values can be compared. Callbacks and
dropped futures are left out, because they do not decide who holds the lease.
The lines of Pekko v2.0.0 are those of
`coordination/src/main/scala/org/apache/pekko/coordination/lease/scaladsl/Lease.scala`.
-/

namespace LeaseOwnership.Spec

/-- `acquired`: the lease goes to `owner` when "no other owner is holding the lease"
(`Lease.scala:24-25`), and stays with its holder otherwise (`Lease.scala:27-28`). -/
def acquired {Owner : Type} [DecidableEq Owner] (holder : Option Owner) (owner : Owner) :
    Option Owner :=
  match holder with
  | none => some owner
  | some h => if h = owner then some owner else some h

/-- `released`: the lease is held "until it is released" by its owner (`Lease.scala:32-33`), so the
release of another owner leaves the holder as it is. -/
def released {Owner : Type} [DecidableEq Owner] (holder : Option Owner) (owner : Owner) :
    Option Owner :=
  if holder = some owner then none else holder

end LeaseOwnership.Spec
