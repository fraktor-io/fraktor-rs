import HeavyQueueGuard
import ExtensionRegistration.Funs
import ExtensionRegistration.Spec

/- crates/fraktor-actor/specs/extension_registry.qnt: `reenters`, used by `mayWait` and `reenter`. -/
namespace ExtensionRegistration.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustCaller := extension.extension_caller.ExtensionCaller

def absCaller : RustCaller → Spec.Caller Usize
  | .Classic (some id) => .knownClassic id
  | .Classic none => .anonymousClassic
  | .Weak (some id) => .knownWeak id
  | .Weak none => .anonymousWeak

theorem reentry_refines (caller owner : RustCaller) :
    extension.extension_caller.ExtensionCaller.reenters caller owner = ok true ↔
      Spec.Reenters (absCaller caller) (absCaller owner) := by
  cases caller with
  | Classic callerContext =>
    cases owner with
    | Classic ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters, eq_comm]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters, eq_comm]
  | Weak callerContext =>
    cases owner with
    | Classic ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters, eq_comm]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.reenters, absCaller, Spec.Reenters, eq_comm]

theorem typed_wait_refines (caller owner : RustCaller) :
    extension.extension_caller.ExtensionCaller.may_wait_for_typed_owner caller owner = ok true ↔
      Spec.MayWaitTyped (absCaller caller) (absCaller owner) := by
  cases caller with
  | Classic callerContext =>
    cases owner with
    | Classic ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.may_wait_for_typed_owner, absCaller, Spec.MayWaitTyped]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.may_wait_for_typed_owner, absCaller, Spec.MayWaitTyped]
  | Weak callerContext =>
    cases owner with
    | Classic ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.may_wait_for_typed_owner, absCaller, Spec.MayWaitTyped]
    | Weak ownerContext =>
      cases callerContext <;> cases ownerContext <;>
        simp [extension.extension_caller.ExtensionCaller.may_wait_for_typed_owner, absCaller, Spec.MayWaitTyped]

end ExtensionRegistration.Proofs
