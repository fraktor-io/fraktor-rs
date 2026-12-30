/-
Proofs about `BufferPoolState` (`crates/actor/domain/src/io/buffer_pool_state.rs`) against the counts of
`crates/actor/kernel/specs/interface/io_buffer_pool_contract.qnt`, which `Spec.lean` translates.

Every theorem holds for every state, also for those that no pool reaches, such as more idle buffers than
the limit, no lease at a release, and the largest counts. So no operation panics.
-/
import IoBufferPool.Funs
import IoBufferPool.Spec

namespace IoBufferPool.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain IoBufferPool.Spec
open io.buffer_pool_state io.buffer_source io.buffer_return

/-- The counts that a state stands for. -/
def poolOf (s : BufferPoolState) : Pool :=
  ⟨s.limit.val, s.idle.val, s.checked_out.val, s.is_shutdown⟩

private theorem u64_saturating_add_val (x y : U64) :
    (core.num.U64.saturating_add x y).val = min U64.max (x.val + y.val) := by
  have hm : UScalar.max UScalarTy.U64 = U64.max := by simp [U64.max_eq]
  have hb : U64.max < 2 ^ 64 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hb)

private theorem u64_saturating_sub_val (x y : U64) :
    (core.num.U64.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.U64.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  have hmax : Max.max 0 (x.bv.toNat - y.bv.toNat) = x.bv.toNat - y.bv.toNat :=
    Nat.max_eq_right (Nat.zero_le _)
  rw [hmax]
  exact Nat.mod_eq_of_lt (by scalar_tac)

/- Informal: a new pool has no buffer. -/
theorem new_refines (limit : Std.Usize) :
    BufferPoolState.new limit ⦃ s => poolOf s = created limit.val ∧ Sound (poolOf s) ⦄ := by
  simp [BufferPoolState.new, poolOf, created, Sound, WP.spec_ok]

/- Informal: `takeBufferFromPool` reuses exactly while a buffer is idle, and else allocates. -/
theorem acquire_refines (s : BufferPoolState) :
    BufferPoolState.acquire s ⦃ source t =>
      (0 < s.idle.val → source = .Reuse ∧ poolOf t = counted (withReused (poolOf s))) ∧
      (s.idle.val = 0 → source = .Allocate ∧ poolOf t = counted (withAllocated (poolOf s))) ⦄ := by
  have hheld := u64_saturating_add_val s.checked_out 1#u64
  unfold BufferPoolState.acquire
  simp only [lift, bind_ok]
  split
  · step as ⟨idle, hidle⟩
    simp only [poolOf, counted, withReused, withAllocated, mostLeases, Pool.mk.injEq]
    scalar_tac
  · simp only [WP.spec_ok]
    change (0 < s.idle.val → _) ∧ (s.idle.val = 0 → _)
    refine ⟨fun _ => ?_, fun _ => ⟨rfl, ?_⟩⟩
    · scalar_tac
    · simp only [poolOf, counted, withAllocated, mostLeases, Pool.mk.injEq]
      scalar_tac

/- Informal: a lease that ends, or that never got its memory, is one lease less. -/
theorem allocation_failed_refines (s : BufferPoolState) :
    BufferPoolState.allocation_failed s ⦃ t => poolOf t = withDropped (poolOf s) ⦄ := by
  have hheld := u64_saturating_sub_val s.checked_out 1#u64
  simp only [BufferPoolState.allocation_failed, lift, bind_ok, WP.spec_ok, poolOf, withDropped,
    Pool.mk.injEq]
  scalar_tac

/- Informal: `offerBufferToPool` keeps the buffer exactly while the pool has room. -/
theorem release_refines (s : BufferPoolState) :
    BufferPoolState.release s ⦃ answer t =>
      (HasRoom (poolOf s) → answer = .Cache ∧ poolOf t = withCached (poolOf s)) ∧
      (¬ HasRoom (poolOf s) → answer = .Drop ∧ poolOf t = withDropped (poolOf s)) ⦄ := by
  have hheld := u64_saturating_sub_val s.checked_out 1#u64
  unfold BufferPoolState.release
  simp only [lift, bind_ok]
  split
  · rename_i hend
    simp [WP.spec_ok, poolOf, withDropped, HasRoom, hend, hheld]
  · rename_i hopen
    split
    · step as ⟨idle, hidle⟩
      rename_i hroom
      have hroom' : s.idle.val < s.limit.val := by scalar_tac
      simp [poolOf, withCached, HasRoom, hopen, hroom', hheld, hidle]
    · rename_i hfull
      have hfull' : ¬ s.idle.val < s.limit.val := by scalar_tac
      simp [WP.spec_ok, poolOf, withDropped, HasRoom, hfull', hheld]

/- Informal: `shutdown` frees every idle buffer and leaves the leases out. -/
theorem shutdown_refines (s : BufferPoolState) :
    BufferPoolState.shutdown s ⦃ freed t =>
      freed.val = s.idle.val ∧ poolOf t = withShutdown (poolOf s) ⦄ := by
  simp [BufferPoolState.shutdown, poolOf, withShutdown, WP.spec_ok]

/- Informal: `idleWithinLimit` and `shutdownKeepsNothing` hold after every step of the contract. -/
theorem sound_preserved (p : Pool) (h : Sound p) :
    Sound (counted (withReused p)) ∧ Sound (counted (withAllocated p)) ∧
      (HasRoom p → Sound (withCached p)) ∧ Sound (withDropped p) ∧ Sound (withShutdown p) := by
  obtain ⟨limit, idle, held, isShutdown⟩ := p
  cases isShutdown <;>
    simp only [Sound, HasRoom, counted, withReused, withAllocated, withCached, withDropped, withShutdown] at * <;>
    scalar_tac

/- Informal: acquire, release, a failure and the end of a pool keep the invariants. -/
theorem operations_keep_sound (s : BufferPoolState) (h : Sound (poolOf s)) :
    BufferPoolState.acquire s ⦃ _ t => Sound (poolOf t) ⦄ ∧
    BufferPoolState.allocation_failed s ⦃ t => Sound (poolOf t) ⦄ ∧
    BufferPoolState.release s ⦃ _ t => Sound (poolOf t) ⦄ ∧
    BufferPoolState.shutdown s ⦃ _ t => Sound (poolOf t) ⦄ := by
  obtain ⟨hreused, hallocated, hcached, hdropped, hshutdown⟩ := sound_preserved (poolOf s) h
  refine ⟨?_, ?_, ?_, ?_⟩
  · apply WP.spec_mono (acquire_refines s)
    rintro ⟨source, t⟩ ⟨hidle, hempty⟩
    change Sound (poolOf t)
    rcases Nat.eq_zero_or_pos s.idle.val with hzero | hpos
    · rwa [(hempty hzero).2]
    · rwa [(hidle hpos).2]
  · apply WP.spec_mono (allocation_failed_refines s)
    intro t ht
    rwa [ht]
  · apply WP.spec_mono (release_refines s)
    rintro ⟨answer, t⟩ ⟨hroom, hfull⟩
    change Sound (poolOf t)
    by_cases hr : HasRoom (poolOf s)
    · rw [(hroom hr).2]
      exact hcached hr
    · rwa [(hfull hr).2]
  · apply WP.spec_mono (shutdown_refines s)
    rintro ⟨freed, t⟩ ⟨_, ht⟩
    change Sound (poolOf t)
    rwa [ht]

/-- A lease whose allocation fails at once. -/
def refused (s : BufferPoolState) : Result BufferPoolState := do
  let (_, t) ← BufferPoolState.acquire s
  BufferPoolState.allocation_failed t

/- Informal: a refused allocation leaves the pool as it was, below the largest count. At that count the
counter stays, so one lease is forgotten. -/
theorem refused_allocation_leaves_no_lease (s : BufferPoolState) (hidle : s.idle.val = 0) :
    refused s ⦃ t => poolOf t =
      { poolOf s with held := min (mostLeases - 1) s.checked_out.val } ⦄ := by
  unfold refused
  apply WP.spec_bind (acquire_refines s)
  rintro ⟨source, t⟩ ⟨_, hempty⟩
  apply WP.spec_mono (allocation_failed_refines t)
  intro u hu
  rw [hu, (hempty hidle).2]
  simp only [poolOf, counted, withAllocated, withDropped, mostLeases, Pool.mk.injEq]
  scalar_tac

end IoBufferPool.Proofs
