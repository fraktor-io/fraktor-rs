import LeaseOwnership.Generated
import LeaseOwnership.Spec

/-! The extracted decisions make every acquire and every release end as
`coordination_lease_example_impl.qnt` says, for every type of owner, and what that means for the
exclusion that Pekko v2.0.0 `Lease.scala:21-63` promises. -/

namespace LeaseOwnership.Proofs

open Aeneas Aeneas.Std Result fraktor_coordination_domain
open LeaseOwnership.Spec

/-- How `owner` sees `holder`: `seen_by` of `crates/coordination/bundle/src/lease/ownership.rs`,
which is not extracted. It only compares the two names. -/
def view {Owner : Type} [DecidableEq Owner] (holder : Option Owner) (owner : Owner) :
    lease_holder.LeaseHolder :=
  match holder with
  | none => .Vacant
  | some h => if h = owner then .SameOwner else .OtherOwner

/-- The views are the whole input of the two decisions: none of the three variants is left out. -/
theorem every_input_is_a_view (v : lease_holder.LeaseHolder) :
    ∃ (holder : Option Bool) (owner : Bool), view holder owner = v := by
  cases v
  · exact ⟨none, true, rfl⟩
  · exact ⟨some true, true, rfl⟩
  · exact ⟨some false, true, rfl⟩

/-- A caller that hands the lease over exactly when `can_acquire` says so does what `acquired` of
the model does. -/
theorem can_acquire_refines_acquired {Owner : Type} [DecidableEq Owner]
    (holder : Option Owner) (owner : Owner) :
    lease_ownership.can_acquire (view holder owner)
      ⦃ r => (if r then some owner else holder) = acquired holder owner ⦄ := by
  cases holder with
  | none => simp [lease_ownership.can_acquire, view, acquired, WP.spec_ok]
  | some h =>
    by_cases hh : h = owner <;> simp [lease_ownership.can_acquire, view, acquired, WP.spec_ok, hh]

/-- A caller that frees the lease exactly when `holds_lease` says so does what `released` of the
model does. -/
theorem holds_lease_refines_released {Owner : Type} [DecidableEq Owner]
    (holder : Option Owner) (owner : Owner) :
    lease_ownership.holds_lease (view holder owner)
      ⦃ r => (if r then none else holder) = released holder owner ⦄ := by
  cases holder with
  | none => simp [lease_ownership.holds_lease, view, released, WP.spec_ok]
  | some h =>
    by_cases hh : h = owner <;> simp [lease_ownership.holds_lease, view, released, WP.spec_ok, hh]

/-- An acquire is granted exactly when no other owner holds the lease (`Lease.scala:24-28`). -/
theorem can_acquire_iff {Owner : Type} [DecidableEq Owner] (holder : Option Owner) (owner : Owner) :
    lease_ownership.can_acquire (view holder owner)
      ⦃ r => r = true ↔ ∀ other, holder = some other → other = owner ⦄ := by
  cases holder with
  | none => simp [lease_ownership.can_acquire, view, WP.spec_ok]
  | some h => by_cases hh : h = owner <;> simp [lease_ownership.can_acquire, view, WP.spec_ok, hh]

/-- `holds_lease` answers `true` exactly for the holder, as `checkLease` does
(`Lease.scala:56-57`). -/
theorem holds_lease_iff {Owner : Type} [DecidableEq Owner] (holder : Option Owner) (owner : Owner) :
    lease_ownership.holds_lease (view holder owner)
      ⦃ r => r = true ↔ holder = some owner ⦄ := by
  cases holder with
  | none => simp [lease_ownership.holds_lease, view, WP.spec_ok]
  | some h => by_cases hh : h = owner <;> simp [lease_ownership.holds_lease, view, WP.spec_ok, hh]

/-- A held lease never goes from its holder to another owner by an acquire. -/
theorem acquire_never_takes_a_held_lease {Owner : Type} [DecidableEq Owner]
    (holder owner : Owner) : acquired (some holder) owner = some holder := by
  by_cases h : holder = owner <;> simp [acquired, h]

/-- The holder keeps the lease until it releases it itself (`Lease.scala:32-33`): a release frees a
held lease exactly when it comes from the holder. -/
theorem release_frees_iff_holder {Owner : Type} [DecidableEq Owner] (holder owner : Owner) :
    released (some holder) owner = none ↔ holder = owner := by
  by_cases h : holder = owner <;> simp [released, h]

/-- After the release of the holder every owner can acquire the lease (`Lease.scala:51`). -/
theorem released_lease_goes_to_any_owner {Owner : Type} [DecidableEq Owner]
    (holder next : Owner) : acquired (released (some holder) holder) next = some next := by
  simp [released, acquired]

end LeaseOwnership.Proofs
