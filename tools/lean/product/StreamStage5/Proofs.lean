/-
Proofs about `fraktor-stream-domain::graph_ops` (#1891, stream stage 5B-1) against the
stage 5A Quint specifications:

| Theorem | Quint spec | Quint invariant / action |
|---|---|---|
| `wire_rejects_already_wired` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge`, `everyWireTakesTwoPorts` |
| `wire_marks_unwired_port` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge` |
| `connect_succeeds_iff_both_ports_are_open` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge`, `refusalsAreAboutTheirPorts` |
| `connect_wires_both_ports` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge`, `everyWireTakesTwoPorts` |
| `failed_wiring_keeps_both_ports` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge`, `refusalsAreAboutTheirPorts` |
| `failed_wiring_names_the_outlet_first` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `addEdge`, `refusalsAreAboutTheirPorts` |
| `builder_stays_usable_after_failed_wiring` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `wiringGoesOnAfterEveryRefusalTest`, `mutantPoisonedTest` |
| `port_is_settled_iff_wired_or_exposed_alone` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `exposesTheOpenPorts`, `onlyOpenPortsAreExposed` |
| `port_is_numbered_iff_it_has_siblings` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `Outlet`, `Inlet` (`MergeIn0`, `MergeIn1`) |
| `ports_of_a_stage_have_different_names` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `Outcome` (`OutletTaken`, `InletTaken`) |
| `free_port_search_picks_only_unwired` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `intoMerge`, `outOfBroadcast`, `theLowestFreePortIsTaken` |
| `free_port_search_keeps_first` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `theLowestFreePortIsTaken` |
| `free_port_search_exhausted_finds_nothing` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `searchesFailOnlyWithoutAFreePort` |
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
| `port_bounds_accepts_in_range` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connect` (the ports of the builder only) |
| `port_bounds_rejects_out_of_range` | `crates/stream/kernel/specs/interface/graph_dsl_topology_contract.qnt` | `connect` (a handle of another builder is outside `OUTLETS` and `INLETS`) |
| `mat_owner_check_accepts_same_owner` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `createSlot0`, `mapSideBranch`, `discardSideBranch` (same builder owner) |
| `mat_owner_check_rejects_foreign_owner` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `ForeignMatValue` cross-builder guard |
| `mat_owner_reindex_shifts_by_offset` | `crates/stream/kernel/specs/interface/blueprint_reuse_values_contract.qnt` | `add_partial_with_attributes` slot/node offset preservation |
-/
import StreamStage5.Types
import StreamStage5.Funs

namespace StreamStage5.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev PortSlot := graph_ops.port_slot.PortSlot
abbrev FreePortSearch := graph_ops.free_port_search.FreePortSearch
abbrev PortName := graph_ops.port_name.PortName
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
-- 1. GraphDSL wiring (`graph_dsl_topology_contract.qnt`)
-- ============================================================================

/- Informal: wiring a port that is already wired is refused, and the error names that port
(`Graph.scala:1718-1721`). -/
theorem wire_rejects_already_wired (s : PortSlot) (n : PortName) (h : s.wired = true) :
    graph_ops.port_slot.PortSlot.wire s n = ok (.Err (.AlreadyWired n)) := by
  simp [graph_ops.port_slot.PortSlot.wire, h]

/- Informal: wiring an unwired port marks it wired and keeps its exposure. -/
theorem wire_marks_unwired_port (s : PortSlot) (n : PortName) (h : s.wired = false) :
    graph_ops.port_slot.PortSlot.wire s n = ok (.Ok { s with wired := true }) := by
  simp [graph_ops.port_slot.PortSlot.wire, h]

/- Informal: an edge is added exactly when neither of its ports has one (`Graph.scala:1711-1723`). -/
theorem connect_succeeds_iff_both_ports_are_open (o i : PortSlot) (on «in» : PortName) :
    (∃ o' i', graph_ops.port_slot.PortSlot.connect (o, on) (i, «in») = ok (o', i', .Ok ())) ↔
      o.wired = false ∧ i.wired = false := by
  cases ho : o.wired <;> cases hi : i.wired <;>
    simp [graph_ops.port_slot.PortSlot.connect, graph_ops.port_slot.PortSlot.wire, ho, hi]

/- Informal: an added edge takes both of its ports and changes nothing else about them
(`Graph.scala:1713-1715`). -/
theorem connect_wires_both_ports (o i o' i' : PortSlot) (on «in» : PortName)
    (h : graph_ops.port_slot.PortSlot.connect (o, on) (i, «in») = ok (o', i', .Ok ())) :
    o' = { o with wired := true } ∧ i' = { i with wired := true } := by
  revert h
  cases ho : o.wired <;> cases hi : i.wired <;>
    simp [graph_ops.port_slot.PortSlot.connect, graph_ops.port_slot.PortSlot.wire, ho, hi]
  intro h1 h2
  exact ⟨h1.symm, h2.symm⟩

/- Informal: a refused edge changes neither of its ports: Pekko assigns `traversalBuilder` only
after `wire` returned (`Graph.scala:1713-1716`). -/
theorem failed_wiring_keeps_both_ports (o i o' i' : PortSlot) (on «in» : PortName)
    (e : GraphWiringError)
    (h : graph_ops.port_slot.PortSlot.connect (o, on) (i, «in») = ok (o', i', .Err e)) :
    o' = o ∧ i' = i := by
  revert h
  cases ho : o.wired <;> cases hi : i.wired <;>
    simp [graph_ops.port_slot.PortSlot.connect, graph_ops.port_slot.PortSlot.wire, ho, hi] <;>
    (intro h1 h2 _; exact ⟨h1.symm, h2.symm⟩)

/- Informal: the refusal names the outlet if that is taken, and the inlet only otherwise
(`Graph.scala:1718-1721`). -/
theorem failed_wiring_names_the_outlet_first (o i o' i' : PortSlot) (on «in» : PortName)
    (e : GraphWiringError)
    (h : graph_ops.port_slot.PortSlot.connect (o, on) (i, «in») = ok (o', i', .Err e)) :
    (o.wired = true ∧ e = .AlreadyWired on) ∨
      (o.wired = false ∧ i.wired = true ∧ e = .AlreadyWired «in») := by
  revert h
  cases ho : o.wired <;> cases hi : i.wired <;>
    simp [graph_ops.port_slot.PortSlot.connect, graph_ops.port_slot.PortSlot.wire, ho, hi] <;>
    (intro _ _ h3; exact h3.symm)

/- Informal: after a refused edge the builder goes on (`ReverseArrowSpec.scala:191-204`): whatever
edge comes next at either port, to any other port, gives what it would have given without the
refusal, and it is added whenever its two ports are open. -/
theorem builder_stays_usable_after_failed_wiring (o i o' i' p : PortSlot)
    (on «in» pn : PortName) (e : GraphWiringError)
    (h : graph_ops.port_slot.PortSlot.connect (o, on) (i, «in») = ok (o', i', .Err e)) :
    graph_ops.port_slot.PortSlot.connect (o', on) (p, pn) =
        graph_ops.port_slot.PortSlot.connect (o, on) (p, pn) ∧
      graph_ops.port_slot.PortSlot.connect (p, pn) (i', «in») =
        graph_ops.port_slot.PortSlot.connect (p, pn) (i, «in») ∧
      (o.wired = false → p.wired = false →
        ∃ o'' p'', graph_ops.port_slot.PortSlot.connect (o', on) (p, pn) = ok (o'', p'', .Ok ())) ∧
      (p.wired = false → i.wired = false →
        ∃ p'' i'', graph_ops.port_slot.PortSlot.connect (p, pn) (i', «in») = ok (p'', i'', .Ok ())) := by
  obtain ⟨rfl, rfl⟩ := failed_wiring_keeps_both_ports o i o' i' on «in» e h
  exact ⟨rfl, rfl, fun ho hp => (connect_succeeds_iff_both_ports_are_open _ _ _ _).2 ⟨ho, hp⟩,
    fun hp hi => (connect_succeeds_iff_both_ports_are_open _ _ _ _).2 ⟨hp, hi⟩⟩

/- Informal: a port lets the graph be built exactly when it is wired or in the shape, and not both:
the shape has the open ports and no others (`Graph.scala:1795-1821`). -/
theorem port_is_settled_iff_wired_or_exposed_alone (s : PortSlot) :
    graph_ops.port_slot.PortSlot.is_settled s = ok true ↔ (s.wired = true ↔ s.exposed = false) := by
  rcases s with ⟨wired, exposed⟩
  cases wired <;> cases exposed <;> simp [graph_ops.port_slot.PortSlot.is_settled]

/- Informal: a port has a number in its name exactly when the stage has more such ports, as `Merge`
does (`Graph.scala:106`) and `Map` does not (`Ops.scala:61-62`). -/
theorem port_is_numbered_iff_it_has_siblings (owner port : Str) (index count : Usize) :
    ∃ n, graph_ops.port_name.PortName.among owner port index count = ok n ∧
      n.owner = owner ∧ n.port = port ∧
      (1 < count.val → n.index = some index) ∧ (count.val ≤ 1 → n.index = none) := by
  unfold graph_ops.port_name.PortName.among
  by_cases h : count > 1#usize
  · refine ⟨_, by simp [h, graph_ops.port_name.PortName.numbered]; rfl, rfl, rfl, ?_, ?_⟩
    · intro _; rfl
    · intro hle; scalar_tac
  · refine ⟨_, by simp [h, graph_ops.port_name.PortName.new]; rfl, rfl, rfl, ?_, ?_⟩
    · intro hlt; scalar_tac
    · intro _; rfl

/- Informal: no two ports of one stage share a name, so a refusal tells which port is taken. -/
theorem ports_of_a_stage_have_different_names (owner port : Str) (i j count : Usize)
    (hi : i.val < count.val) (hj : j.val < count.val) (hij : i ≠ j) :
    graph_ops.port_name.PortName.among owner port i count ≠
      graph_ops.port_name.PortName.among owner port j count := by
  have hlt : 1 < count.val := by scalar_tac
  obtain ⟨n, hn, -, -, hin, -⟩ := port_is_numbered_iff_it_has_siblings owner port i count
  obtain ⟨m, hm, -, -, him, -⟩ := port_is_numbered_iff_it_has_siblings owner port j count
  rw [hn, hm]
  intro h
  have hnm : n = m := by simpa using h
  have := hin hlt
  rw [hnm, him hlt] at this
  exact hij (by simpa using this.symm)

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

/- Informal: a search to which every offered port was wired finds nothing, whatever index it
holds; the caller names the junction (`Graph.scala:1832,1840`). -/
theorem free_port_search_exhausted_finds_nothing (i : Usize) :
    graph_ops.free_port_search.FreePortSearch.result { found := false, index := i } = ok none := by
  simp [graph_ops.free_port_search.FreePortSearch.result]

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

/- Informal: an output that leaves while others run takes along the pull that it still owes, and no other
(`UnzipWithApply.scala.template:87-94`, `Graph.scala:737-748`). -/
theorem broadcast_leaving_output_owes_no_pull (d : BroadcastDemand) (wasPending : Bool)
    (h : 1 < d.downstreams_running.val) :
    ∃ d', graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish d false wasPending = ok (some d') ∧
      d'.downstreams_running.val = d.downstreams_running.val - 1 ∧
      d'.pending_count.val = d.pending_count.val - (if wasPending then 1 else 0) := by
  have one_less (n : U32) (pos : 0 < n.val) : ∃ m, n - 1#u32 = ok m ∧ m.val = n.val - 1 := by
    have spec : n - 1#u32 ⦃ m => m.val = n.val - 1 ⦄ := by
      step as ⟨ m, hm ⟩
      scalar_tac
    cases difference : n - 1#u32 <;> simp_all
  have hgt : ¬ d.downstreams_running <= 1#u32 := by scalar_tac
  obtain ⟨running, hr, hrv⟩ := one_less d.downstreams_running (by scalar_tac)
  unfold graph_ops.broadcast_demand.BroadcastDemand.on_downstream_finish
  cases wasPending
  · exact ⟨⟨d.pending_count, running⟩, by simp [hgt, hr], hrv, by simp⟩
  · by_cases hp : d.pending_count > 0#u32
    · obtain ⟨pending, hq, hqv⟩ := one_less d.pending_count (by scalar_tac)
      exact ⟨⟨pending, running⟩, by simp [hgt, hp, hr, hq], hrv, by simpa using hqv⟩
    · refine ⟨⟨d.pending_count, running⟩, by simp [hgt, hp, hr], hrv, ?_⟩
      show d.pending_count.val = _
      scalar_tac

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
