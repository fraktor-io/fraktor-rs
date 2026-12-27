/-
The actions pushByte, writeDelayAck and writeAck of
crates/stream/kernel/specs/interface/tcp_coalesce_writes_contract.qnt
over arbitrary byte counts, thresholds and round budgets.
-/
import TcpCoalescePolicy.Funs

namespace TcpCoalescePolicy.Proofs

open Aeneas Aeneas.Std Result
open fraktor_stream_kernel_domain.tcp.tcp_coalesce_policy
open fraktor_stream_kernel_domain.tcp.tcp_write_action

abbrev Policy := TcpCoalescePolicy

/-- A batch committed to the transport has no pending probe. -/
def Sent (r : Result (TcpWriteAction × Policy)) : Prop :=
  ∃ p, r = ok (.FlushNow, p) ∧ p.write_in_progress = true ∧ p.delay_pending = false ∧
    p.delay_countdown = 0#u32

/-- TcpStages.scala:282-286. The configured budget applies to each new batch. -/
theorem starts_idle (rounds : U32) (limit : Usize) :
    TcpCoalescePolicy.new rounds limit = ok ⟨rounds, limit, false, false, 0#u32, 0#usize⟩ := by
  rfl

/-- TcpStages.scala:474-475. A push cannot replace an outstanding operation. -/
theorem on_push_in_progress_buffers_only (p : Policy) (before n : Usize) (busy : p.write_in_progress = true) :
    p.on_push before n = ok (.BufferOnly, p) := by
  simp [TcpCoalescePolicy.on_push, busy]

/-- TcpStages.scala:476-478 and reference.conf:143-144. -/
theorem on_push_disabled_flushes_immediately (p : Policy) (before n : Usize)
    (idle : p.write_in_progress = false) (off : p.coalesce_writes = 0#u32) :
    Sent (p.on_push before n) := by
  simp [TcpCoalescePolicy.on_push, idle, TcpCoalescePolicy.start_batch, off, Sent, TcpCoalescePolicy.flush]

/-- TcpStages.scala:476-478. Capacity is tested before appending the new element. -/
theorem already_full_before_push_flushes (p : Policy) (before n : Usize)
    (idle : p.write_in_progress = false) (full : before ≥ p.write_buffer_size) :
    Sent (p.on_push before n) := by
  unfold TcpCoalescePolicy.on_push TcpCoalescePolicy.start_batch
  split_ifs <;> simp_all [Sent, TcpCoalescePolicy.flush]

/-- TcpStages.scala:474-485. Even a first element larger than the threshold starts with an empty write. -/
theorem push_with_room_before_append_probes (p : Policy) (before n : Usize)
    (idle : p.write_in_progress = false) (enabled : p.coalesce_writes ≠ 0#u32)
    (room : before < p.write_buffer_size) :
    ∃ q, p.on_push before n = ok (.ScheduleDelay, q) ∧ q.delay_pending = true ∧
      q.write_in_progress = true ∧ q.previous_buffer_len = n ∧ q.delay_countdown = p.coalesce_writes := by
  simp [TcpCoalescePolicy.on_push, idle, TcpCoalescePolicy.start_batch, enabled, not_le.mpr room]

/-- TcpStages.scala:362-371. Even a zero budget cannot wrap back to a positive one. -/
theorem on_write_delay_ack_flushes_on_idle_or_exhausted_or_full (p : Policy) (n : Usize)
    (pending : p.delay_pending = true)
    (stop : p.delay_countdown ≤ 1#u32 ∨ n = p.previous_buffer_len ∨ n ≥ p.write_buffer_size) :
    Sent (p.on_write_delay_ack n) := by
  unfold TcpCoalescePolicy.on_write_delay_ack
  split_ifs <;> simp_all [Sent, TcpCoalescePolicy.flush]

/-- TcpStages.scala:347-350,362-371,479-485. For every first element the probe precedes
the payload, even if the element fills or exceeds the threshold. An unchanged batch flushes
on the first transport acknowledgement. -/
theorem first_write_waits_for_transport (p : Policy) (n : Usize) (idle : p.write_in_progress = false)
    (enabled : p.coalesce_writes ≠ 0#u32) (limit : 0#usize < p.write_buffer_size) :
    ∃ q, p.on_push 0#usize n = ok (.ScheduleDelay, q) ∧ q.write_in_progress = true ∧
      q.delay_pending = true ∧ Sent (q.on_write_delay_ack n) := by
  obtain ⟨q, probe, pending, busy, length, _⟩ :=
    push_with_room_before_append_probes p 0#usize n idle enabled limit
  exact ⟨q, probe, busy, pending, on_write_delay_ack_flushes_on_idle_or_exhausted_or_full
    q n pending (.inr (.inl length.symm))⟩

/-- TcpStages.scala:362-371. A probe only applies to a waiting batch. -/
theorem stale_delay_ack_ignored (p : Policy) (n : Usize) (inactive : p.delay_pending = false) :
    p.on_write_delay_ack n = ok (.BufferOnly, p) := by
  simp [TcpCoalescePolicy.on_write_delay_ack, inactive]

/-- TcpStages.scala:366 and reference.conf:127-133. Every further probe consumes one round. -/
theorem on_write_delay_ack_schedule_strictly_decreases_countdown (p q : Policy) (n : Usize)
    (scheduled : p.on_write_delay_ack n = ok (.ScheduleDelay, q)) :
    q.delay_countdown.val + 1 = p.delay_countdown.val ∧ q.delay_countdown < p.delay_countdown ∧
    q.previous_buffer_len = n ∧ q.delay_pending = true := by
  unfold TcpCoalescePolicy.on_write_delay_ack at scheduled
  split_ifs at scheduled <;> simp only [TcpCoalescePolicy.flush, lift, bind_ok, Result.ok.injEq,
    Prod.mk.injEq, reduceCtorEq, false_and, true_and] at scheduled
  subst q
  have dec : (core.num.U32.saturating_sub p.delay_countdown 1#u32).val = p.delay_countdown.val - 1 := by
    have bound : p.delay_countdown.bv.toNat < 2 ^ UScalarTy.U32.numBits := p.delay_countdown.bv.isLt
    simp only [UScalar.val, core.num.U32.saturating_sub, UScalar.saturating_sub, BitVec.toNat_ofNat]
    have one : (1#u32 : U32).bv.toNat = 1 := by decide
    rw [one]
    exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) bound)
  simp only [dec]
  exact ⟨by scalar_tac, by scalar_tac, trivial, by assumption⟩

/-- TcpStages.scala:374-375. Closing can proceed after the final acknowledgement. -/
theorem on_write_ack_empty_marks_idle (p : Policy)
    (busy : p.write_in_progress = true) (wire : p.delay_pending = false) :
    ∃ q, p.on_write_ack 0#usize = ok (.MarkIdle, q) ∧ q.write_in_progress = false ∧ q.delay_pending = false := by
  simp [TcpCoalescePolicy.on_write_ack, busy, wire, TcpCoalescePolicy.clear, TcpCoalescePolicy.new]

/-- TcpStages.scala:376-377. Queued bytes at capacity or with probing disabled go directly to the wire. -/
theorem on_write_ack_nonempty_respects_threshold_and_disabled (p : Policy) (n : Usize)
    (busy : p.write_in_progress = true) (wire : p.delay_pending = false) (bytes : n ≠ 0#usize)
    (send : p.coalesce_writes = 0#u32 ∨ n ≥ p.write_buffer_size) :
    Sent (p.on_write_ack n) := by
  unfold TcpCoalescePolicy.on_write_ack TcpCoalescePolicy.start_batch
  split_ifs <;> simp_all [Sent, TcpCoalescePolicy.flush]

/-- TcpStages.scala:378-381. A queued short batch gets a fresh budget. -/
theorem write_ack_rearms_delay (p : Policy) (n : Usize)
    (busy : p.write_in_progress = true) (wire : p.delay_pending = false) (bytes : n ≠ 0#usize)
    (enabled : p.coalesce_writes ≠ 0#u32) (room : n < p.write_buffer_size) :
    ∃ q, p.on_write_ack n = ok (.ScheduleDelay, q) ∧ q.delay_pending = true ∧
      q.delay_countdown = p.coalesce_writes ∧ q.previous_buffer_len = n := by
  simp [TcpCoalescePolicy.on_write_ack, busy, wire, bytes, TcpCoalescePolicy.start_batch, enabled, not_le.mpr room]

/-- TcpStages.scala:373-381. Only an outstanding transport write can be acknowledged. -/
theorem spurious_write_ack_ignored (p : Policy) (n : Usize)
    (inactive : p.write_in_progress = false ∨ p.delay_pending = true) :
    p.on_write_ack n = ok (.BufferOnly, p) := by
  unfold TcpCoalescePolicy.on_write_ack
  split_ifs <;> simp_all

/-- TcpStages.scala:282-286. Clearing outstanding work restores the initial configuration. -/
theorem clear_restores_idle (p : Policy) :
    p.clear = ok ⟨p.coalesce_writes, p.write_buffer_size, false, false, 0#u32, 0#usize⟩ := by
  rfl

end TcpCoalescePolicy.Proofs
