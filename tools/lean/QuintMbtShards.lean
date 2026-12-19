-- SPDX-License-Identifier: Apache-2.0
import QuintMbtShards.Funs

open Aeneas Aeneas.Std Result
namespace quint_mbt_shards_domain

/-- The kernel source tests are always split across the shards with the kernel replays. -/
theorem kernel_in_kernel_pool (unit : Option Package) (target : Target) :
    place ⟨Origin.Kernel, unit, target⟩ = ok Placement.KernelPool := rfl

/-- A registration the command cannot run as written is rejected, whatever it names. -/
theorem malformed_rejected (unit : Option Package) (target : Target) :
    place ⟨Origin.Malformed, unit, target⟩ = ok Placement.Malformed := rfl

/-- A registration fails as missing exactly when it names a package target that does not exist. -/
theorem missing_iff (r : Registration) :
    place r = ok Placement.Missing ↔
      (r.origin = Origin.Package ∨ r.origin = Origin.OtherStep) ∧ r.target = Target.Absent := by
  obtain ⟨o, u, t⟩ := r
  cases o <;> cases t <;> rcases u with _ | (_ | _) <;> simp [place, owner]

/-- A registration fails as unowned exactly when this command would run it, its target exists and
no shard owns its package. -/
theorem unowned_iff (r : Registration) :
    place r = ok Placement.Unowned ↔
      r.origin = Origin.Package ∧ r.unit = none ∧ r.target ≠ Target.Absent := by
  obtain ⟨o, u, t⟩ := r
  cases o <;> cases t <;> rcases u with _ | (_ | _) <;> simp [place, owner]

/-- A registration that another step of ci.yml replays never runs in this job. -/
theorem other_step_runs_nowhere (unit : Option Package) (target : Target) (shard : Std.U32) :
    ∃ p, place ⟨Origin.OtherStep, unit, target⟩ = ok p ∧ runs_on p shard = ok false := by
  cases target
  · exact ⟨_, rfl, rfl⟩
  · exact ⟨_, rfl, rfl⟩
  · exact ⟨_, rfl, rfl⟩

/-- A rejected registration never runs: the whole run fails instead. -/
theorem rejected_never_runs (shard : Std.U32) :
    runs_on Placement.Missing shard = ok false ∧ runs_on Placement.Malformed shard = ok false ∧
      runs_on Placement.Unowned shard = ok false := ⟨rfl, rfl, rfl⟩

/-- An owned package whose target exists runs in the shard that owns it, and in no other. -/
theorem owned_runs_only_on_owner (unit : Package) (target : Target) (shard : Std.U32)
    (present : target ≠ Target.Absent) :
    ∃ p o, place ⟨Origin.Package, some unit, target⟩ = ok p ∧ owner unit = ok o ∧
      (runs_on p shard = ok true ↔ shard = o) := by
  have hLib (o : Std.U32) : runs_on (Placement.Lib o) shard = ok true ↔ shard = o := by
    constructor <;> intro h <;> simp_all [runs_on]
  have hTest (o : Std.U32) : runs_on (Placement.Test o) shard = ok true ↔ shard = o := by
    constructor <;> intro h <;> simp_all [runs_on]
  cases unit <;> cases target
  · exact ⟨_, _, by simp [place, owner], by simp [owner], hLib 1#u32⟩
  · exact ⟨_, _, by simp [place, owner], by simp [owner], hTest 1#u32⟩
  · exact absurd rfl present
  · exact ⟨_, _, by simp [place, owner], by simp [owner], hLib 3#u32⟩
  · exact ⟨_, _, by simp [place, owner], by simp [owner], hTest 3#u32⟩
  · exact absurd rfl present

/-- A replay outside the kernel pool runs in at most one shard. -/
theorem runs_in_at_most_one_shard (p : Placement) (s1 s2 : Std.U32)
    (outside : p ≠ Placement.KernelPool)
    (h1 : runs_on p s1 = ok true) (h2 : runs_on p s2 = ok true) : s1 = s2 := by
  cases p <;> simp_all [runs_on]

/-- The owners are shard 1 (`fraktor-testkit`) and shard 3 (`fraktor-actor`). -/
theorem owner_values (unit : Package) (o : Std.U32) (h : owner unit = ok o) : o = 1#u32 ∨ o = 3#u32 := by
  cases unit <;> simp [owner] at h <;> subst h <;> simp

/-- `accepts` holds exactly for shard counts equal to `SHARDS` and shards from 1 to `SHARDS`. -/
theorem accepts_iff (shard shards : Std.U32) :
    accepts shard shards = ok true ↔ shards = SHARDS ∧ 1#u32 ≤ shard ∧ shard ≤ SHARDS := by
  unfold accepts
  by_cases h1 : shards = SHARDS <;> by_cases h2 : 1#u32 ≤ shard <;> simp [h1, h2]

end quint_mbt_shards_domain
