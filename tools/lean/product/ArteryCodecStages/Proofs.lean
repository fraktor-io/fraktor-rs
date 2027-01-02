-- SPDX-License-Identifier: Apache-2.0
import ArteryCodecStages.Funs

/-! Parallel lanes in `crates/remote/kernel/specs/interface/artery_codec_lanes_contract.qnt`.
The two-lane witnesses for `ordered` and `fanout` generalize to any machine word. -/

namespace ArteryCodecStages
open Aeneas Aeneas.Std Result
open fraktor_remote_domain.artery_codec_stage.encode_failure
open fraktor_remote_domain.artery_codec_stage.encode_failure_action
open fraktor_remote_domain.artery_codec_stage.inbound_lane_partition
open fraktor_remote_domain.artery_codec_stage.lane_duplication_plan
open fraktor_remote_domain.artery_codec_stage.recipient_retry
open fraktor_remote_domain.artery_codec_stage.recipient_retry_action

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

/-- Codecs.scala:524-560. The first lookup makes an envelope wait exactly when its recipient is an
unresolved remote path that is not banned, and then with 20 attempts left (Codecs.scala:396). -/
theorem only_an_unbanned_unresolved_recipient_waits (unresolved banned : Bool) :
    on_decoded_recipient unresolved banned ⦃ action =>
      if unresolved && !banned then ∃ n, action = .Wait n ∧ n.val = 20 else action = .Forward ⦄ := by
  unfold on_decoded_recipient
  cases unresolved <;> cases banned <;> simp [RECIPIENT_RETRY_ATTEMPTS]

/-- Codecs.scala:605-608. An actor that exists gets its message at the next retry, whatever is left. -/
theorem a_resolved_recipient_ends_the_wait (left : Std.U32) :
    on_retried_recipient false left = ok .Forward := by
  simp [on_retried_recipient]

/-- Codecs.scala:609-625. A failed retry uses up one attempt, and only the one without any left bans. -/
theorem a_failed_retry_uses_one_attempt (left : Std.U32) :
    on_retried_recipient true left ⦃ action =>
      if left.val = 0 then action = .Ban else ∃ n, action = .Wait n ∧ n.val + 1 = left.val ⦄ := by
  unfold on_retried_recipient
  simp only [ite_true]
  split
  · step as ⟨n, hn⟩
    have hpos : left.val ≠ 0 := by scalar_tac
    simp only [hpos, ite_false]
    exact ⟨n, rfl, by scalar_tac⟩
  · have hzero : left.val = 0 := by scalar_tac
    simp [hzero]

/-- `Lasts k action`: exactly `k` failed retries follow `action`, and the last of them bans. -/
inductive Lasts : Nat → RecipientRetryAction → Prop
  | ban : Lasts 0 .Ban
  | wait {k : Nat} {left : Std.U32} {next : RecipientRetryAction} :
      on_retried_recipient true left = ok next → Lasts k next → Lasts (k + 1) (.Wait left)

/-- Codecs.scala:605-625. Any wait is finite: with `n` attempts left, `n + 1` retries are made. -/
theorem every_wait_is_bounded (k : Nat) (left : Std.U32) (h : left.val = k) :
    Lasts (k + 1) (.Wait left) := by
  induction k generalizing left with
  | zero =>
    have hs := a_failed_retry_uses_one_attempt left
    cases he : on_retried_recipient true left <;> simp [he, h] at hs
    subst hs
    exact .wait he .ban
  | succ k ih =>
    have hs := a_failed_retry_uses_one_attempt left
    cases he : on_retried_recipient true left <;> simp [he, h] at hs
    obtain ⟨n, hn, hv⟩ := hs
    subst hn
    exact .wait he (ih n hv)

/-- Codecs.scala:393-396,549-555,605-625. A recipient that never appears is looked up 21 more times. -/
theorem an_absent_recipient_is_retried_twenty_one_times :
    ∃ action, on_decoded_recipient true false = ok action ∧ Lasts 21 action := by
  have hs := only_an_unbanned_unresolved_recipient_waits true false
  cases he : on_decoded_recipient true false <;> simp [he] at hs
  obtain ⟨n, hn, hv⟩ := hs
  exact ⟨_, rfl, hn ▸ every_wait_is_bounded 20 n hv⟩

/-- Codecs.scala:619-623. A set of at most 100 banned recipients stays that small after one more. -/
theorem banned_recipients_stay_bounded (count : Std.Usize) (h : count.val ≤ 100) :
    forgets_banned_recipients count ⦃ clears =>
      (if clears then 0 else count.val) + 1 ≤ 100 ∧ (clears = true ↔ 100 ≤ count.val) ⦄ := by
  unfold forgets_banned_recipients
  simp only [WP.spec_ok, BANNED_RECIPIENT_CAPACITY, decide_eq_true_eq]
  split <;> scalar_tac

/-- `encoded` of `crates/remote/kernel/specs/interface/artery_encode_failure_contract.qnt`. The stage fails for a
system message, whatever refused it, and for nothing else (Codecs.scala:179-184). -/
theorem only_a_system_message_fails_the_stage (system overflow : Bool) :
    on_encode_failure system overflow ⦃ action => action = .FailStage ↔ system = true ⦄ := by
  cases system <;> cases overflow <;> simp [on_encode_failure]

/-- `onlyOversizedMessagesAreDropped` of the same contract. A message is published as dropped exactly when it
overflowed the buffer and is no system message (Codecs.scala:185-206). -/
theorem only_an_oversized_ordinary_message_is_dropped (system overflow : Bool) :
    on_encode_failure system overflow ⦃ action =>
      action = .DropOversized ↔ (system = false ∧ overflow = true) ⦄ := by
  cases system <;> cases overflow <;> simp [on_encode_failure]

end ArteryCodecStages
