-- SPDX-License-Identifier: Apache-2.0
import QuintMbtShards.Funs

open Aeneas Aeneas.Std Result
namespace quint_mbt_shards_domain

/-- A registration by manifest is always split across the shards with the kernel replays. -/
theorem manifest_in_kernel_pool (unit : Option Package) (target : Target) :
    place ⟨true, unit, target⟩ = ok Placement.KernelPool := rfl

/-- A registration fails the run exactly when it names a package target that does not exist. -/
theorem missing_iff (r : Registration) :
    place r = ok Placement.Missing ↔ r.by_manifest = false ∧ r.target = Target.Absent := by
  obtain ⟨m, u, t⟩ := r
  cases m <;> cases t <;> rcases u with _ | (_ | _) <;> simp [place, owner]

/-- A package no shard owns never runs in this job, whatever its target. -/
theorem unowned_runs_nowhere (target : Target) (shard : Std.U32) :
    ∃ p, place ⟨false, none, target⟩ = ok p ∧ runs_on p shard = ok false := by
  cases target
  · exact ⟨_, rfl, rfl⟩
  · exact ⟨_, rfl, rfl⟩
  · exact ⟨_, rfl, rfl⟩

/-- An owned package whose target exists runs in the shard that owns it, and in no other. -/
theorem owned_runs_only_on_owner (unit : Package) (target : Target) (shard : Std.U32)
    (present : target ≠ Target.Absent) :
    ∃ p o, place ⟨false, some unit, target⟩ = ok p ∧ owner unit = ok o ∧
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
