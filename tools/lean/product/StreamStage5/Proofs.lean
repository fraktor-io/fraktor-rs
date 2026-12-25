/-
Proofs about `fraktor-stream-kernel-domain::graph_ops` (#1891, stream stage 5B-1) against the
stage 5A Quint specifications:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `wire_rejects_already_wired` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectDuplicateRejected`, `noDoubleWireAccepted` |
| `wire_marks_unwired_port` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectEdge00` |
| `unexposed_unwired_port_is_unsettled` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `finalizeGraph`, `builtGraphHasNoHiddenUnwiredPorts` |
| `wired_exposed_port_is_unsettled` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `finalizeGraph` (`not(in1Wired and in1Exposed)`), `builtGraphHasNoHiddenUnwiredPorts` |
| `free_port_search_picks_only_unwired` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectAutoFanIn`, `autoAllocNeverPicksWiredPort` |
| `free_port_search_keeps_first` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectAutoFanIn` (lowest free index) |
| `free_port_search_exhausted_rejects` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectAutoExhaustedRejected` |
| `finalize_built_iff_all_settled` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `finalizeGraph`, `builtGraphHasNoHiddenUnwiredPorts` |
| `failed_wiring_rejects_builder` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectDuplicateRejected` / `connectAutoExhaustedRejected` |
| `rejected_builder_stays_rejected` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `buildStatus == 2` is terminal |
| `broadcast_non_eager_requires_eager_cancel` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `init` (`port1NonEager` only with `eagerCancel`) |
| `broadcast_eager_cancel_respects_non_eager_mask` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastCancel1`, `bcastEagerCancelRespectsNonEagerMask` |
| `broadcast_eager_finish_cancels` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastCancel1`, `bcastEagerCancelRespectsNonEagerMask` |
| `broadcast_last_downstream_always_cancels` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastCancel1` (`not(out0Open)`) |
| `broadcast_pulls_upstream_iff_pending_zero` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastPull0` / `bcastPull1`, `bcastNeverPullsBeforeAllRunningPulled` |
| `broadcast_never_pulls_twice` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastNeverPullsBeforeAllRunningPulled` |
| `broadcast_on_pull_decrements_pending` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastPull0` / `bcastPull1` |
| `broadcast_push_resets_pending_to_running` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `bcastPush` |
| `balance_wait_for_all_blocks_dispatch` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `balPull0`, `balanceWaitForAllRespected` |
| `balance_without_wait_dispatches_at_once` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `balPull0` (`not(waitForAll)`) |
| `balance_eager_finish_cancels` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `balCancel1` (`eagerCancel`) |
| `balance_release_on_unpulled_cancel` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `balCancel1`, `balanceWaitForAllRespected` |
| `fan_in_eager_finish_closes_all` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `upstream0Finish` / `upstream1Finish` (`willEagerClose`) |
| `fan_in_normal_finish_decrements` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `upstream0Finish` / `upstream1Finish` |
| `fan_in_never_completes_with_pending` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `mergeEmit` / `upstream0Finish` / `upstream1Finish` (`allDrained`) |
| `fan_in_completes_when_closed_and_drained` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `mergeEmit` (`stageState' = 1`) |
| `priority_offer_skips_unavailable` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `mergePrioritizedPick`, `prioritizedOnlyPicksAvailableWithPositiveWeight` |
| `priority_start_rejects_no_available` | `crates/stream/kernel/specs/interface/fanin_merge_variants_contract.qnt` | `mergePrioritizedPick` (`in0Avail or in1Avail`) |
| `concat_advance_moves_by_one` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `concatActiveFinish` |
| `concat_exhausted_cursor_stays` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `concatActiveFinish` (`stageState' = 1`) |
| `interleave_counter_stays_below_segment_size` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `interleavePush`, `interleaveCounterBoundedAndWraps` |
| `independent_bidi_leaves_other_channel_open` | `crates/stream/kernel/specs/interface/bidi_coupled_flow_contract.qnt` | `uncoupledChannelsStayIndependent` |
| `coupled_bidi_completes_other_channel` | `crates/stream/kernel/specs/interface/bidi_coupled_flow_contract.qnt` | `ch1Complete`, `ch2Complete`, `coupledAnyCompleteCompletesBoth`; normal `ch1Cancel`, `ch2Cancel` |
| `coupled_bidi_fails_other_channel` | `crates/stream/kernel/specs/interface/bidi_coupled_flow_contract.qnt` | `ch1Fail`, `ch2Fail`, `coupledAnyFailOrCancelPropagates` |
| `or_else_primary_closes_open_fallback` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `orElsePrimaryPush`, `orElseCancelsSecondaryOnFirstPrimaryPush` |
| `or_else_closed_primary_switches_iff_fallback_open` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `orElsePrimaryFinish` |
| `or_else_open_primary_remains_selected` | `crates/stream/kernel/specs/interface/concat_interleave_orelse_contract.qnt` | `orElsePrimaryPush` |
| `wire_tap_observer_does_not_control_upstream` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `wireTapTapCancel`, `wireTapNeverCancelsMainOnTapClose` |
| `wire_tap_main_controls_upstream` | `crates/stream/kernel/specs/interface/fanout_routing_contract.qnt` | `wireTapMainPull` |
| `port_bounds_accepts_in_range` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connectEdge00` (in-range stage/port bounds) |
| `port_bounds_rejects_out_of_range` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `UnknownPort` out-of-range guard |
| `mat_owner_check_accepts_same_owner` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `createSlot0`, `mapSideBranch`, `discardSideBranch` (same builder owner) |
| `mat_owner_check_rejects_foreign_owner` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `ForeignMatValue` cross-builder guard |
| `mat_owner_reindex_shifts_by_offset` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `add_partial_with_attributes` slot/node offset preservation |
-/
import StreamStage5.Types
import StreamStage5.Funs

namespace StreamStage5.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev PortSlot := graph_ops.port_slot.PortSlot
abbrev FreePortSearch := graph_ops.free_port_search.FreePortSearch
abbrev GraphBuildStatus := graph_ops.graph_build_status.GraphBuildStatus
abbrev GraphWiringError := graph_ops.graph_wiring_error.GraphWiringError
abbrev BroadcastCancelPolicy := graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy
abbrev BroadcastDemand := graph_ops.broadcast_demand.BroadcastDemand
abbrev BalanceDemand := graph_ops.balance_demand.BalanceDemand
abbrev PartitionTarget := graph_ops.partition_target.PartitionTarget
abbrev FanInUpstreams := graph_ops.fan_in_upstreams.FanInUpstreams
abbrev PriorityDraw := graph_ops.priority_draw.PriorityDraw
abbrev PriorityPick := graph_ops.priority_pick.PriorityPick
abbrev ConcatCursor := graph_ops.concat_cursor.ConcatCursor
abbrev InterleaveCursor := graph_ops.interleave_cursor.InterleaveCursor

-- ============================================================================
-- 1. GraphDSL wiring (`graph_dsl_topology.qnt`)
-- ============================================================================

/- Informal: wiring a port that is already wired is rejected with `AlreadyWired`. -/
theorem wire_rejects_already_wired (s : PortSlot) (h : s.wired = true) :
    graph_ops.port_slot.PortSlot.wire s = ok (.Err .AlreadyWired) := by
  simp [graph_ops.port_slot.PortSlot.wire, h]

/- Informal: wiring an unwired port marks it wired and keeps its exposure. -/
theorem wire_marks_unwired_port (s : PortSlot) (h : s.wired = false) :
    graph_ops.port_slot.PortSlot.wire s = ok (.Ok { s with wired := true }) := by
  simp [graph_ops.port_slot.PortSlot.wire, h]

/- Informal: a port that is neither wired nor exposed blocks finalization. -/
theorem unexposed_unwired_port_is_unsettled :
    graph_ops.port_slot.PortSlot.is_settled { wired := false, exposed := false } = ok false := by
  simp [graph_ops.port_slot.PortSlot.is_settled]

/- Informal: an exposed port that is also wired blocks finalization: the shape must expose open
ports only. -/
theorem wired_exposed_port_is_unsettled :
    graph_ops.port_slot.PortSlot.is_settled { wired := true, exposed := true } = ok false := by
  simp [graph_ops.port_slot.PortSlot.is_settled]

/- Informal: the first port a search picks is unwired, and its index is the offered one. -/
theorem free_port_search_picks_only_unwired (s s' : FreePortSearch) (i : Usize) (slot : PortSlot)
    (h : graph_ops.free_port_search.FreePortSearch.offer s i slot = ok s')
    (hnew : s.found = false) (hfound : s'.found = true) :
    slot.wired = false ∧ s'.index = i := by
  unfold graph_ops.free_port_search.FreePortSearch.offer at h
  cases hw : slot.wired <;> simp only [hnew, hw, Bool.false_eq_true, ↓reduceIte, ok.injEq] at h <;>
    subst h <;> simp_all

/- Informal: once a free port is found, later offers keep it (lowest index wins). -/
theorem free_port_search_keeps_first (s : FreePortSearch) (i : Usize) (slot : PortSlot)
    (h : s.found = true) :
    graph_ops.free_port_search.FreePortSearch.offer s i slot = ok s := by
  simp [graph_ops.free_port_search.FreePortSearch.offer, h]

/- Informal: when every offered port is wired, automatic allocation fails with `NoFreePort`. -/
theorem free_port_search_exhausted_rejects (i : Usize) :
    graph_ops.free_port_search.FreePortSearch.result { found := false, index := i } =
      ok (.Err .NoFreePort) := by
  simp [graph_ops.free_port_search.FreePortSearch.result]

/- Informal: a building graph is built exactly when every port is settled. -/
theorem finalize_built_iff_all_settled (b : Bool) :
    graph_ops.graph_build_status.GraphBuildStatus.finalize .Building b = ok .Built ↔ b = true := by
  cases b <;> simp [graph_ops.graph_build_status.GraphBuildStatus.finalize]

/- Informal: a failed wiring step rejects a building graph. -/
theorem failed_wiring_rejects_builder :
    graph_ops.graph_build_status.GraphBuildStatus.after_step .Building false = ok .Rejected := by
  simp [graph_ops.graph_build_status.GraphBuildStatus.after_step]

/- Informal: a rejected builder stays rejected and refuses further wiring. -/
theorem rejected_builder_stays_rejected (step finalized : Bool) :
    graph_ops.graph_build_status.GraphBuildStatus.after_step .Rejected step = ok .Rejected ∧
    graph_ops.graph_build_status.GraphBuildStatus.finalize .Rejected finalized = ok .Rejected ∧
    graph_ops.graph_build_status.GraphBuildStatus.ensure_building .Rejected =
      ok (.Err .BuilderRejected) := by
  simp [graph_ops.graph_build_status.GraphBuildStatus.after_step,
    graph_ops.graph_build_status.GraphBuildStatus.finalize,
    graph_ops.graph_build_status.GraphBuildStatus.ensure_building]

-- ============================================================================
-- 2. Fan-out routing (`fanout_routing.qnt`)
-- ============================================================================

/- Informal: `nonEagerCancelOutputs` without `eagerCancel` is rejected. -/
theorem broadcast_non_eager_requires_eager_cancel :
    graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy.new false true = ok none := by
  simp [graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy.new]

/- Informal: a non-eager output never cancels the stage eagerly, while an eager output of an
eager policy always does. -/
theorem broadcast_eager_cancel_respects_non_eager_mask (p : BroadcastCancelPolicy) :
    graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy.cancels_stage_eagerly p true = ok false ∧
    (p.eager_cancel = true →
      graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy.cancels_stage_eagerly p false = ok true) := by
  cases p with
  | mk eager => cases eager <;> simp [graph_ops.broadcast_cancel_policy.BroadcastCancelPolicy.cancels_stage_eagerly]

/- Informal: an eager cancellation always cancels the stage. -/
theorem broadcast_eager_finish_cancels (d : BroadcastDemand) (wasPending : Bool) :
    graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish d true wasPending = ok none := by
  simp [graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish]

/- Informal: cancelling the last running output always cancels the stage. -/
theorem broadcast_last_downstream_always_cancels (d : BroadcastDemand) (eager wasPending : Bool)
    (h : d.downstreams_running.val ≤ 1) :
    graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish d eager wasPending = ok none := by
  have hle : d.downstreams_running <= 1#u32 := by scalar_tac
  cases eager <;> simp [graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish, hle]

/- Informal: with upstream not yet pulled, the broadcast pulls exactly when no running output is
pending. -/
theorem broadcast_pulls_upstream_iff_pending_zero (d : BroadcastDemand) :
    graph_ops.broadcast_demand.BroadcastDemand.should_pull_upstream d false = ok true ↔
      d.pending_count = 0#u32 := by
  by_cases h : d.pending_count = 0#u32 <;>
    simp [graph_ops.broadcast_demand.BroadcastDemand.should_pull_upstream, h]

/- Informal: an upstream that was already pulled is never pulled again. -/
theorem broadcast_never_pulls_twice (d : BroadcastDemand) :
    graph_ops.broadcast_demand.BroadcastDemand.should_pull_upstream d true = ok false := by
  by_cases h : d.pending_count = 0#u32 <;>
    simp [graph_ops.broadcast_demand.BroadcastDemand.should_pull_upstream, h]

/- Informal: a pull from a pending output decrements `pendingCount` by one. -/
theorem broadcast_on_pull_decrements_pending (d : BroadcastDemand) (h : 0 < d.pending_count.val) :
    graph_ops.broadcast_demand.BroadcastDemand.on_pull d ⦃ d' =>
      d'.pending_count.val = d.pending_count.val - 1 ∧ d'.downstreams_running = d.downstreams_running ⦄ := by
  unfold graph_ops.broadcast_demand.BroadcastDemand.on_pull
  have hgt : d.pending_count > 0#u32 := by scalar_tac
  simp only [hgt, ↓reduceIte]
  step as ⟨ dec, hdec ⟩
  scalar_tac

/- Informal: a push makes every running output pending again. -/
theorem broadcast_push_resets_pending_to_running (d : BroadcastDemand) :
    graph_ops.broadcast_demand.BroadcastDemand.on_push d =
      ok { pending_count := d.downstreams_running, downstreams_running := d.downstreams_running } := by
  simp [graph_ops.broadcast_demand.BroadcastDemand.on_push]

/- Informal: with `waitForAllDownstreams`, no element is dispatched before any output pulls. -/
theorem balance_wait_for_all_blocks_dispatch (n : U32) (h : 0 < n.val) :
    (do
      let d ← graph_ops.balance_demand.BalanceDemand.new n true
      graph_ops.balance_demand.BalanceDemand.may_dispatch d) = ok false := by
  have hne : n ≠ 0#u32 := by scalar_tac
  simp [graph_ops.balance_demand.BalanceDemand.new, graph_ops.balance_demand.BalanceDemand.may_dispatch, hne]

/- Informal: without `waitForAllDownstreams`, elements are dispatched from the start. -/
theorem balance_without_wait_dispatches_at_once (n : U32) :
    (do
      let d ← graph_ops.balance_demand.BalanceDemand.new n false
      graph_ops.balance_demand.BalanceDemand.may_dispatch d) = ok true := by
  simp [graph_ops.balance_demand.BalanceDemand.new, graph_ops.balance_demand.BalanceDemand.may_dispatch]

/- Informal: an eager cancellation always cancels the balance. -/
theorem balance_eager_finish_cancels (d : BalanceDemand) (hasPulled : Bool) :
    graph_ops.balance_demand.BalanceDemand.on_downstream_finish d true hasPulled = ok none := by
  simp [graph_ops.balance_demand.BalanceDemand.on_downstream_finish]

/- Informal: cancelling the last output that has not pulled releases `waitForAllDownstreams`. -/
theorem balance_release_on_unpulled_cancel (d : BalanceDemand)
    (hneed : d.need_downstream_pulls.val = 1) (hrun : 2 ≤ d.downstreams_running.val) :
    graph_ops.balance_demand.BalanceDemand.on_downstream_finish d false false ⦃ r =>
      ∃ d', r = some d' ∧ d'.need_downstream_pulls.val = 0 ∧
        d'.downstreams_running.val = d.downstreams_running.val - 1 ⦄ := by
  unfold graph_ops.balance_demand.BalanceDemand.on_downstream_finish
  have hgt : ¬ (d.downstreams_running <= 1#u32) := by scalar_tac
  have hpos : d.need_downstream_pulls > 0#u32 := by scalar_tac
  simp only [Bool.false_eq_true, ↓reduceIte, hgt, hpos]
  step as ⟨ need, hneed' ⟩
  step as ⟨ run, hrun' ⟩
  exact ⟨_, rfl, by scalar_tac, by scalar_tac⟩

-- ============================================================================
-- 3. Fan-in merge (`fanin_merge_variants.qnt`)
-- ============================================================================

/- Informal: with `eagerComplete`, the first completion closes every input. -/
theorem fan_in_eager_finish_closes_all (u : FanInUpstreams) (h : u.eager_complete = true) :
    graph_ops.fan_in_upstreams.FanInUpstreams.on_upstream_finish u = ok { u with running := 0#u32 } := by
  simp [graph_ops.fan_in_upstreams.FanInUpstreams.on_upstream_finish, h]

/- Informal: without `eagerComplete`, each completion closes one input. -/
theorem fan_in_normal_finish_decrements (u : FanInUpstreams) (he : u.eager_complete = false)
    (h : 0 < u.running.val) :
    graph_ops.fan_in_upstreams.FanInUpstreams.on_upstream_finish u ⦃ u' =>
      u'.running.val = u.running.val - 1 ∧ u'.eager_complete = false ⦄ := by
  unfold graph_ops.fan_in_upstreams.FanInUpstreams.on_upstream_finish
  have hne : u.running ≠ 0#u32 := by scalar_tac
  simp only [he, Bool.false_eq_true, ↓reduceIte, hne]
  step as ⟨ dec, hdec ⟩
  scalar_tac

/- Informal: a fan-in stage never completes while an element is pending. -/
theorem fan_in_never_completes_with_pending (u : FanInUpstreams) :
    graph_ops.fan_in_upstreams.FanInUpstreams.should_complete u true = ok false := by
  by_cases h : u.running = 0#u32 <;>
    simp [graph_ops.fan_in_upstreams.FanInUpstreams.should_complete, h]

/- Informal: a fan-in stage completes once every input is closed and nothing is pending. -/
theorem fan_in_completes_when_closed_and_drained (u : FanInUpstreams) (h : u.running = 0#u32) :
    graph_ops.fan_in_upstreams.FanInUpstreams.should_complete u false = ok true := by
  simp [graph_ops.fan_in_upstreams.FanInUpstreams.should_complete, h]

/- Informal: an input without an element is never selected. -/
theorem priority_offer_skips_unavailable (d : PriorityDraw) (priority : U64) :
    graph_ops.priority_draw.PriorityDraw.offer d false priority = ok (.Skip d) := by
  simp [graph_ops.priority_draw.PriorityDraw.offer]

/- Informal: with no available input there is nothing to draw. -/
theorem priority_start_rejects_no_available (random : U64) :
    graph_ops.priority_draw.PriorityDraw.start random 0#u64 = ok none := by
  simp [graph_ops.priority_draw.PriorityDraw.start]

-- ============================================================================
-- 4. Concat and Interleave (`concat_interleave_orelse.qnt`)
-- ============================================================================

/- Informal: advancing a cursor that is not exhausted moves to the next input. -/
theorem concat_advance_moves_by_one (c : ConcatCursor) (h : c.active.val < c.input_ports.val) :
    graph_ops.concat_cursor.ConcatCursor.advance c ⦃ c' =>
      c'.active.val = c.active.val + 1 ∧ c'.input_ports = c.input_ports ⦄ := by
  unfold graph_ops.concat_cursor.ConcatCursor.advance
  have hlt : c.active < c.input_ports := by scalar_tac
  simp only [hlt, ↓reduceIte]
  step as ⟨ next, hnext ⟩
  scalar_tac

/- Informal: an exhausted cursor stays exhausted. -/
theorem concat_exhausted_cursor_stays (c : ConcatCursor) (h : c.input_ports.val ≤ c.active.val) :
    graph_ops.concat_cursor.ConcatCursor.advance c = ok c := by
  have hnlt : ¬ (c.active < c.input_ports) := by scalar_tac
  simp [graph_ops.concat_cursor.ConcatCursor.advance, hnlt]

/- Informal: the segment counter stays below the segment size and wraps to zero on a switch. -/
theorem interleave_counter_stays_below_segment_size (c : InterleaveCursor)
    (h : c.counter.val < c.segment_size.val) :
    graph_ops.interleave_cursor.InterleaveCursor.on_push c ⦃ p =>
      p.1.counter.val < p.1.segment_size.val ∧ p.1.segment_size = c.segment_size ∧
        (p.2 = true → p.1.counter.val = 0) ⦄ := by
  unfold graph_ops.interleave_cursor.InterleaveCursor.on_push
  step as ⟨ next, hnext ⟩
  split
  · simp only [WP.spec_ok]
    simp
    scalar_tac
  · simp only [WP.spec_ok]
    simp
    scalar_tac

theorem independent_bidi_leaves_other_channel_open (outcome : lifecycle.stage_outcome.StageOutcome) :
    graph_ops.bidi_termination.BidiTermination.opposite .Independent outcome = ok none := by
  rfl

theorem coupled_bidi_completes_other_channel :
    graph_ops.bidi_termination.BidiTermination.opposite .Coupled .Complete = ok (some .Complete) := by
  rfl

theorem coupled_bidi_fails_other_channel :
    graph_ops.bidi_termination.BidiTermination.opposite .Coupled .Fail = ok (some .Fail) := by
  rfl

theorem or_else_primary_closes_open_fallback (fallback_open : Bool) :
    graph_ops.or_else_input.OrElseInput.closes_fallback .Primary fallback_open = ok fallback_open := by
  rfl

theorem or_else_closed_primary_switches_iff_fallback_open (fallback_open : Bool) :
    graph_ops.or_else_input.OrElseInput.select false fallback_open = ok (some .Fallback) ↔
      fallback_open = true := by
  cases fallback_open <;> simp [graph_ops.or_else_input.OrElseInput.select]

theorem or_else_open_primary_remains_selected (fallback_open : Bool) :
    graph_ops.or_else_input.OrElseInput.select true fallback_open = ok (some .Primary) := by
  rfl

theorem wire_tap_observer_does_not_control_upstream :
    graph_ops.wire_tap_branch.WireTapBranch.controls_upstream .Tap = ok false := by
  rfl

theorem wire_tap_main_controls_upstream :
    graph_ops.wire_tap_branch.WireTapBranch.controls_upstream .Main = ok true := by
  rfl

-- ============================================================================
-- 6. Blueprint reuse port bounds & Mat owner checks (#107)
-- ============================================================================

/- Informal: a port whose stage and port index are in bounds is accepted. -/
theorem port_bounds_accepts_in_range (stage port stage_count port_count : Usize)
    (hs : stage < stage_count) (hp : port < port_count) :
    graph_ops.port_bounds.PortBounds.check stage port stage_count port_count = ok (.Ok ()) := by
  simp [graph_ops.port_bounds.PortBounds.check, hs, hp]

/- Informal: a port whose stage or port index is out of bounds is rejected with `UnknownPort`. -/
theorem port_bounds_rejects_out_of_range (stage port stage_count port_count : Usize)
    (h : ¬(stage < stage_count) ∨ ¬(port < port_count)) :
    graph_ops.port_bounds.PortBounds.check stage port stage_count port_count =
      ok (.Err .UnknownPort) := by
  cases h with
  | inl hs => simp [graph_ops.port_bounds.PortBounds.check, hs]
  | inr hp =>
    by_cases hs : stage < stage_count <;>
      simp [graph_ops.port_bounds.PortBounds.check, hs, hp]

/- Informal: a `Mat` handle used with its owning builder is accepted. -/
theorem mat_owner_check_accepts_same_owner (owner : Usize) :
    graph_ops.mat_owner_check.MatOwnerCheck.check_owner owner owner = ok (.Ok ()) := by
  simp [graph_ops.mat_owner_check.MatOwnerCheck.check_owner]

/- Informal: a `Mat` handle from another builder is rejected with `ForeignMatValue`. -/
theorem mat_owner_check_rejects_foreign_owner (expected actual : Usize) (h : expected ≠ actual) :
    graph_ops.mat_owner_check.MatOwnerCheck.check_owner expected actual =
      ok (.Err .ForeignMatValue) := by
  simp [graph_ops.mat_owner_check.MatOwnerCheck.check_owner, h]

/- Informal: reindexing a slot by an offset that does not overflow shifts it by exactly that offset. -/
theorem mat_owner_reindex_shifts_by_offset (index offset : Usize)
    (h : index.val + offset.val ≤ Usize.max) :
    ∃ r, graph_ops.mat_owner_check.MatOwnerCheck.reindex index offset = ok (some r) ∧
      r.val = index.val + offset.val := by
  unfold graph_ops.mat_owner_check.MatOwnerCheck.reindex
  have hspec := Usize.checked_add_bv_spec index offset
  cases hadd : Usize.checked_add index offset with
  | none =>
    simp only [hadd] at hspec
    scalar_tac
  | some r =>
    simp only [hadd] at hspec
    exact ⟨r, rfl, by scalar_tac⟩

end StreamStage5.Proofs
