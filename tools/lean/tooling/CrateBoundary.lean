-- SPDX-License-Identifier: Apache-2.0
import CrateBoundary.Funs

open Aeneas Aeneas.Std Result
namespace crate_boundary_domain
open package_family dependency_family dependency_kind verdict

/-- A config crate is allowed exactly the dependencies inside its own family, in every kind. -/
theorem outbound_family_closed (d : DependencyFamily) (k : DependencyKind) (o : Bool) :
    boundary_verdict .Config d k o = ok .Allowed ↔ (d = .ConfigEntry ∨ d = .ConfigInner) := by
  cases d <;> simp [boundary_verdict]

/-- A package that is neither a facade nor a config crate never reaches config. -/
theorem inbound_kernel_free (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigEntry ∨ d = .ConfigInner) :
    boundary_verdict .Other d k o = ok .ReachesConfig := by
  rcases h with rfl | rfl <;> rfl

/-- A facade reaches config only through an optional normal dependency on an entry crate. -/
theorem facade_optional_only (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigEntry ∨ d = .ConfigInner) :
    boundary_verdict .Integrator d k o = ok .Allowed ↔ (d = .ConfigEntry ∧ k = .Normal ∧ o = true) := by
  rcases h with rfl | rfl <;> cases k <;> cases o <;> simp [boundary_verdict]

/-- A config crate never depends on a crate from outside the workspace, in any kind. -/
theorem external_crates_rejected (k : DependencyKind) (o : Bool) :
    boundary_verdict .Config .External k o = ok .ExternalCrate := by
  rfl

end crate_boundary_domain
