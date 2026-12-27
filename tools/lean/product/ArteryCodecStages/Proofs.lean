-- SPDX-License-Identifier: Apache-2.0
import ArteryCodecStages.Funs

/-! Parallel lanes in `crates/remote/kernel/specs/interface/artery_codec_lanes_contract.qnt`.
The two-lane witnesses for `ordered` and `fanout` generalize to any machine word. -/

namespace ArteryCodecStages
open Aeneas Aeneas.Std Result
open fraktor_remote_kernel_domain.artery_codec_stage.inbound_lane_partition
open fraktor_remote_kernel_domain.artery_codec_stage.lane_duplication_plan

/-- ArteryTransport.scala:484-497,1039-1042. Every destination has a usable lane,
including the magnitude of the most negative signed hash. -/
theorem lane_index_always_in_bounds (n : Std.Usize) (key peer : Std.U64) :
    partition_inbound_lane n key peer ⦃ i => i.val < max 1 n.val ⦄ := by
  unfold partition_inbound_lane
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · have hn : 1 < n.val := by scalar_tac
    rw [max_eq_right (Nat.le_of_lt hn : 1 ≤ n.val)]
    step*
    split <;> simp only [bind_ok] <;> step*

/-- Codecs.scala:762-777,829-843. Each eligible marker has one delivery per lane.
An ordinary input has just one delivery, even with multiple lanes. -/
theorem handshake_and_flush_reach_every_lane (n : Std.Usize) (handshake flush : Bool) :
    duplication_count n handshake flush ⦃ count =>
      count.val = if handshake || flush then max 1 n.val else 1 ⦄ := by
  unfold duplication_count
  cases handshake <;> cases flush <;> split <;> simp <;> scalar_tac

/-- ArteryTransport.scala:484-497. Two successive evaluations always succeed with
a common bounded destination, independent of either message's position. -/
theorem same_recipient_and_origin_same_lane (n : Std.Usize) (key peer : Std.U64) :
    ∃ i : Std.Usize, i.val < max 1 n.val ∧ partition_inbound_lane n key peer = ok i ∧
      ∀ (key' peer' : Std.U64), key'.val = key.val → peer'.val = peer.val →
        partition_inbound_lane n key' peer' = ok i := by
  have h := lane_index_always_in_bounds n key peer
  cases he : partition_inbound_lane n key peer <;> simp [he] at h
  rename_i i
  refine ⟨i, by scalar_tac, rfl, ?_⟩
  intro k p hk hp
  have : k = key := by scalar_tac
  have : p = peer := by scalar_tac
  subst k p
  exact he

/-- ArteryTransport.scala:484-497. The unpartitioned route has no second lane. -/
theorem zero_and_one_lane_safe (key peer : Std.U64) :
    partition_inbound_lane 0#usize key peer = ok 0#usize ∧
    partition_inbound_lane 1#usize key peer = ok 0#usize := by
  simp [partition_inbound_lane]

end ArteryCodecStages
