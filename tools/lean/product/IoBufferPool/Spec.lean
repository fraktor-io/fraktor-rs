/-
The counts of a buffer pool, translated from the Quint contract
`crates/actor/kernel/specs/interface/io_buffer_pool_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. A definition has the name it has there. The contract knows each buffer; here only their
numbers matter. Counts are natural numbers here, so none wraps around.
-/

namespace IoBufferPool.Spec

/-- The numbers of `State`: `limit`, the length of `idle`, the size of `held` and `isShutdown`. -/
structure Pool where
  limit : Nat
  idle : Nat
  held : Nat
  isShutdown : Bool

/-- `created` (`io/DirectByteBufferPool.scala:38-40`). -/
def created (limit : Nat) : Pool := ⟨limit, 0, 0, false⟩

/-- `hasRoom`: a buffer that comes back is kept (`io/DirectByteBufferPool.scala:69`). -/
def HasRoom (s : Pool) : Prop := s.isShutdown = false ∧ s.idle < s.limit

/-- `withReused`: an idle buffer goes out (`io/DirectByteBufferPool.scala:51-55`). -/
def withReused (s : Pool) : Pool := { s with idle := s.idle - 1, held := s.held + 1 }

/-- `withAllocated`: a new buffer goes out (`io/DirectByteBufferPool.scala:58-59`). -/
def withAllocated (s : Pool) : Pool := { s with held := s.held + 1 }

/-- `withCached`: a buffer becomes idle (`io/DirectByteBufferPool.scala:69-72`). -/
def withCached (s : Pool) : Pool := { s with idle := s.idle + 1, held := s.held - 1 }

/-- `withDropped`: a buffer is freed (`io/DirectByteBufferPool.scala:73-81`). -/
def withDropped (s : Pool) : Pool := { s with held := s.held - 1 }

/-- `withShutdown`: no buffer stays idle, and the leases stay out. -/
def withShutdown (s : Pool) : Pool := { s with idle := 0, isShutdown := true }

/-- The largest count of leases that the counter holds. -/
def mostLeases : Nat := 18446744073709551615

/-- The counter of the leases stays at its largest value. -/
def counted (s : Pool) : Pool := { s with held := min mostLeases s.held }

/-- `idleWithinLimit` and `shutdownKeepsNothing`. -/
def Sound (s : Pool) : Prop := s.idle ≤ s.limit ∧ (s.isShutdown = true → s.idle = 0)

end IoBufferPool.Spec
