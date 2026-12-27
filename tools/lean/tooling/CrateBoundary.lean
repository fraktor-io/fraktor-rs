-- SPDX-License-Identifier: Apache-2.0
import CrateBoundary.ClusterFamily
import CrateBoundary.Funs

open Aeneas Aeneas.Std Result
namespace crate_boundary_domain
open package_family dependency_family dependency_kind verdict

/-- A config crate is allowed exactly the dependencies inside its own family, in every kind. -/
theorem outbound_family_closed (d : DependencyFamily) (k : DependencyKind) (o : Bool) :
    boundary_verdict .Config d k o = ok .Allowed ↔
      (d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) := by
  cases d <;> simp [boundary_verdict]

/-- A package that is neither a facade, nor a config crate, nor a kernel with an exception never reaches config. -/
theorem inbound_kernel_free (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) :
    boundary_verdict .Other d k o = ok .ReachesConfig := by
  rcases h with rfl | rfl | rfl <;> rfl

/-- The approved exception of the remote kernel (2026-12-27, #3101) is one edge: the remote kernel reaches config exactly
through a normal dependency on the config kernel, and every other edge into config is reported. -/
theorem remote_kernel_exception_only (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) :
    (boundary_verdict .RemoteKernel d k o = ok .Allowed ↔ (d = .ConfigKernel ∧ k = .Normal)) ∧
      (¬(d = .ConfigKernel ∧ k = .Normal) → boundary_verdict .RemoteKernel d k o = ok .ReachesConfig) := by
  rcases h with rfl | rfl | rfl <;> cases k <;> simp [boundary_verdict]

/-- The approved exception of the cluster kernel (2026-12-27, #884) is one edge: the cluster kernel reaches
config exactly through a normal dependency on the config kernel, and every other edge into config is
reported. -/
theorem cluster_kernel_exception_only (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) :
    (boundary_verdict .ClusterKernel d k o = ok .Allowed ↔ (d = .ConfigKernel ∧ k = .Normal)) ∧
      (¬(d = .ConfigKernel ∧ k = .Normal) → boundary_verdict .ClusterKernel d k o = ok .ReachesConfig) := by
  rcases h with rfl | rfl | rfl <;> cases k <;> simp [boundary_verdict]

/-- Over every package outside the family, an edge into config is allowed only as one of the two approved
exceptions or as an optional normal dependency of a facade on an entry crate. -/
theorem config_reached_only_by_facade_or_exception (p : PackageFamily) (d : DependencyFamily)
    (k : DependencyKind) (o : Bool) (hp : p ≠ .Config)
    (h : d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) :
    boundary_verdict p d k o = ok .Allowed ↔
      (((p = .RemoteKernel ∨ p = .ClusterKernel) ∧ d = .ConfigKernel ∧ k = .Normal) ∨
        (p = .Integrator ∧ d ≠ .ConfigInner ∧ k = .Normal ∧ o = true)) := by
  rcases h with rfl | rfl | rfl <;> cases p <;> cases k <;> cases o <;>
    simp_all [boundary_verdict]

/-- A facade reaches config only through an optional normal dependency on an entry crate. -/
theorem facade_optional_only (d : DependencyFamily) (k : DependencyKind) (o : Bool)
    (h : d = .ConfigKernel ∨ d = .ConfigFacade ∨ d = .ConfigInner) :
    boundary_verdict .Integrator d k o = ok .Allowed ↔
      ((d = .ConfigKernel ∨ d = .ConfigFacade) ∧ k = .Normal ∧ o = true) := by
  rcases h with rfl | rfl | rfl <;> cases k <;> cases o <;> simp [boundary_verdict]

/-- A config crate never depends on a crate from outside the workspace, in any kind. -/
theorem external_crates_rejected (k : DependencyKind) (o : Bool) :
    boundary_verdict .Config .External k o = ok .ExternalCrate := by
  rfl

end crate_boundary_domain
