/-
Proofs about `fraktor-stream-kernel-domain` (#1884) against the Stage 1A Quint specifications:

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `pull_in_requires_open_in_ready` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `pullIn` precondition, `atMostOneActivePhase` |
| `push_requires_out_ready` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `pushOut` precondition, `noPushWithoutPull` |
| `push_uses_demand_and_enqueues_iff_open` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `pushOut` / `pushOutIgnored`, `noPushWithoutPull` |
| `cancel_discards_element_iff_upstream_open` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `cancelDiscardsElement` / `cancelIn`, `cancelKeepsElementOfEndedUpstream` / `cancelDiscardsElementOfOpenUpstream` |
| `cancel_discards_element_iff_cancel_reaches_upstream` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `cancelIn` / `deliverCancel`, `cancelKeepsElementOfEndedUpstream` / `cancelDiscardsElementOfOpenUpstream` |
| `decode_never_push_after_cancel` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `deliverPush` / `deliverCancel`, `noPushDeliveredAfterCancel` |
| `decode_push_before_close` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `deliverPush` / `deliverCompleteOrFail`, `pendingPushDeliveredBeforeClose` |
| `fail_sets_out_closed` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `failOut`, `failedFlagRequiresOutClosed` |
| `non_positive_request_rejected` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `outRequestNonPositive`, `outputNonPositiveRequestFailsAndCancels` |
| `saturating_demand_bounds` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `outRequestAny`, `outputDemandWithinBounds` |
| `consume_demand_decrements_positive` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `outDeliverNext`, `outputNoDeliveryWithoutDemand` |
| `consume_demand_zero_is_none` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `outDeliverNext`, `outputNoDeliveryWithoutDemand` |
| `batch_size_bounds` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `BATCH_SIZE` / `inDequeueToStage`, `inputRequestedMatchesBufferBudget` |
| `on_next_preserves_budget` | `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt` | `inReceiveNext`, `inputBufferNeverOverruns` |
| `not_completed_while_keep_going` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `finalizeStageAction`, `noFinalizationWhilePortsOpenOrKeepGoing` |
| `disable_keep_going_triggers_only_when_was_set` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `disableKeepGoing`, `noFinalizationWhilePortsOpenOrKeepGoing` |
| `complete_strategy_never_fails` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `fail_strategy_always_fails` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `propagate_failure_distinguishes_normal_cancel` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `resolveCancellationStrategy`, `cancellationStrategyMatchesPekko` |
| `complete_aborts_chased_push` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `completeOutWithChase`, `chasedTerminalAlwaysReenqueued` |
| `fail_aborts_chased_push` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `failOutWithChase`, `chasedTerminalAlwaysReenqueued` |
| `cancel_aborts_chased_pull` | `crates/stream/kernel/specs/interface/port_protocol_contract.qnt` | `cancelInWithChase`, `chasedTerminalAlwaysReenqueued` |
| `consume_never_exceeds_limit` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `executeOneQueued`, `boundedEventExecution` |
| `chase_budget_bounded_by_both` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `executeOneQueued`, `boundedChasing` |
| `fuzzing_zero_chase_never_consumes` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `chasePushStep` / `chasePullStep`, `boundedChasing` |
| `complete_defers_while_emitting` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `completeStageWhileEmitting`, `emittingDefersCompletion` |
| `flush_closes_when_deferred` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `flushPendingEmit`, `emittingDefersCompletion` |
| `fail_aborts_emitting` | `crates/stream/kernel/specs/interface/stage_lifecycle_contract.qnt` | `failStageWhileEmitting`, `emittingAbortedOnFail` |
| `resume_keeps_stage_open` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `superviseResume`, `supervisionDirectiveConsistent` |
| `restart_resets_and_keeps_open` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `superviseRestart`, `supervisionDirectiveConsistent` |
| `stop_fails_stage` | `crates/stream/kernel/specs/interface/graph_interpreter_contract.qnt` | `superviseStop`, `supervisionDirectiveConsistent` |
| `most_specific_picks_head_match` | `crates/stream/kernel/specs/interface/attributes_resolution_contract.qnt` | `pushGraphAttributes` / `pushStageAttributes`, `mostSpecificWinsOverDefault` |
| `most_specific_concat_prefers_front` | `crates/stream/kernel/specs/interface/subgraph_attributes_contract.qnt` | `mostSpecific`, `concatLookupPrefersFront`, `mostSpecificDispWins` |
| `least_specific_picks_tail_match` | `crates/stream/kernel/specs/interface/attributes_resolution_contract.qnt` | `pushGraphAttributes`, `leastSpecificMatchesTail` |
| `is_async_iff_boundary_or_dispatcher` | `crates/stream/kernel/specs/interface/attributes_resolution_contract.qnt` | `pushGraphAsyncBoundaryOnly` / `pushGraphAttributes`, `isAsyncMatchesBoundaryOrDispatcher` |
| `empty_attributes_not_async` | `crates/stream/kernel/specs/interface/attributes_resolution_contract.qnt` | `init`, `isAsyncMatchesBoundaryOrDispatcher` |
| `keep_plans_reduce_two_values_to_one` | `crates/stream/kernel/specs/interface/traversal_builder_contract.qnt` | `applyKeepLeft/Right/Both/None`, `matStackNonNegativeAndFinalOne` |
| `transform_preserves_stack_depth` | `crates/stream/kernel/specs/interface/traversal_builder_contract.qnt` | `applyTransformMat`, `matStackNonNegativeAndFinalOne` |
| `pop_on_empty_stack_rejected` | `crates/stream/kernel/specs/interface/traversal_builder_contract.qnt` | `matStackNonNegativeAndFinalOne` |
| `local_in_slot_monotonic_after_step` | `crates/stream/kernel/specs/interface/async_island_boundary_contract.qnt` | `wireInSlot`, `localSlotMonotonicPerIsland` |
| `exit_island_preserves_parent_next_local_slot` | `crates/stream/kernel/specs/interface/async_island_boundary_contract.qnt` | `enterIsland` / `exitIsland`, `localSlotMonotonicPerIsland` |
| `wire_locality_iff_same_island` | `crates/stream/kernel/specs/interface/async_island_boundary_contract.qnt` | `wireOutSameIsland` / `wireOutCrossIsland`, `crossIslandAlwaysUsesBoundary` |
| `buffer_selection_rejects_zero` | `crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt` | `selectZeroSizeBuffer`, `bufferSelectionMatchesPekko` |
| `buffer_selection_small_uses_fixed` | `crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt` | `selectBufferKind`, `bufferSelectionMatchesPekko` |
| `modulo_rebase_preserves_used_and_residue` | `crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt` | `bufModuloRebase`, `ringGrowthPreservesCount` |
| `ring_bounds_valid_implies_power_of_two_and_ordered` | `crates/stream/kernel/specs/interface/fanout_ring_buffer_contract.qnt` | `bufWrite` / `bufWriteRejectedFull`, `ringSizeWithinMaxAndCursorOrder` |
| `recover_budget_negative_unlimited` | `crates/stream/kernel/specs/interface/supervision_recovery_contract.qnt` | `recoverWithSwitch` (`maxRetries < 0`), `recoverWithRespectsMaxRetries` |
| `recover_budget_bounded_stops_at_max` | `crates/stream/kernel/specs/interface/supervision_recovery_contract.qnt` | `recoverWithExhausted`, `recoverWithRespectsMaxRetries` |
| `recover_budget_within_bound_increments` | `crates/stream/kernel/specs/interface/supervision_recovery_contract.qnt` | `recoverWithSwitch`, `recoverWithRespectsMaxRetries` |
| `cancel_cause_normal_iff_not_failure` | `crates/stream/kernel/specs/interface/cancellation_lifecycle_contract.qnt` | `doOnCancelTrigger`, `doOnCancelClassifiesNormalCause` |
| `delayed_cancel_suppressed_after_terminal` | `crates/stream/kernel/specs/interface/cancellation_lifecycle_contract.qnt` | `upstreamComplete` / `delayTimerExpire`, `alternateTerminalSuppressesDelay` |
| `first_element_gate_fires_once` | `crates/stream/kernel/specs/interface/cancellation_lifecycle_contract.qnt` | `doOnFirstElem`, `doOnFirstBoundedByRestarts` |
| `buffer_fail_strategy_fails_when_full` | `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` | `bufEnqueue` (`state.overflow == Fail`, `state.bufLen == BUFFER_CAP` → `phase: Failed`), `bufferSizeNeverExceedsCap` |
| `buffer_backpressure_stops_pull_when_reaching_cap` | `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` | `bufEnqueue` (`state.overflow == Backpressure`, `queued == BUFFER_CAP` → `inPulled: false`), `backpressureStopsPullWhenFull` |
| `buffer_drop_strategies_never_fail` | `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` | `bufEnqueue` (`state.overflow ∈ {DropHead, DropTail, DropBuffer}` → `phase: Running`), `bufferSizeNeverExceedsCap` |
| `batch_budget_defers_when_cost_exceeds_left` | `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` | `batchPushDeferPending` (`state.hasAgg`, `cost > state.batchLeft` → `hasPending: true`, `inPulled: false`), `batchPendingBackpressures` |
| `batch_flush_restores_budget_after_emit` | `crates/stream/kernel/specs/interface/rate_buffer_ops_contract.qnt` | `batchPullFlush` (`not(state.hasPending)` → `batchLeft: BATCH_MAX`, `hasAgg: false`), `batchPreservesPendingOnFlush` |
| `length_field_too_large_precedes_negative` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `lengthFieldDecision`, `frameWithinMaximum` |
| `length_field_negative_ignored_when_computed` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `lengthFieldDecision` (`custom`) |
| `length_field_below_minimum_rejected` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `lengthFieldDecision` |
| `length_field_accept_iff` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `lengthFieldDecision` |
| `delimiter_overflow_monotonic` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `delimiterOverflow` / `pushByte`, `frameWithinMaximum` |
| `outer_byte_class_closed` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `outerByteClass` / `jsonOpen`, `jsonDepthNonNegative` |
| `parse_loop_fails_after_limit` | `crates/stream/kernel/specs/interface/io_framing_contract.qnt` | `parseNoProgress` (`RECURSION_LIMIT`), `parseLoopBounded` |
| `chunk_read_short_or_empty_is_eof` | `crates/stream/kernel/specs/interface/io_file_contract.qnt` | `isEndOfFile`, `sourceCompletesAfterAllChunks` |
| `dispatcher_override_wins` | `crates/stream/kernel/specs/interface/io_file_contract.qnt` | `selectDispatcher` |
| `sink_pull_gate_needs_two_free_slots` | `crates/stream/kernel/specs/interface/io_stream_converters_contract.qnt` | `mayPull`, `atMostOnePullOutstanding` |
| `sink_pull_gate_no_double_pull` | `crates/stream/kernel/specs/interface/io_stream_converters_contract.qnt` | `mayPull`, `atMostOnePullOutstanding` |
| `read_request_valid_iff` | `crates/stream/kernel/specs/interface/io_stream_converters_contract.qnt` | `readArgsValid` |
| `output_stream_permits_start_with_the_whole_buffer` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `initial` (`MAX_BUFFER`), `permitsAreConserved` |
| `output_stream_acquire_after_stop_is_detached` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `written` (`over`), `writeAfterCancellationFailsTest` |
| `output_stream_acquire_without_permit_waits` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `written`, `writerWaitsOnlyForAPermit` |
| `output_stream_acquire_takes_one_permit` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `written` / `withChunkSent`, `permitsAreConserved` |
| `output_stream_release_gives_one_permit` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `pushed`, `permitsAreConserved` |
| `output_stream_release_at_the_maximum_keeps_the_count` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `pushed` (beyond the bound of the model) |
| `output_stream_release_after_stop_changes_nothing` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `permitsAreConserved` (`over`) |
| `output_stream_stop_keeps_the_count_and_is_final` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `ended`, `everyWriteIsAnswered` |
| `output_stream_release_undoes_acquire` | `crates/stream/kernel/specs/interface/output_stream_source_contract.qnt` | `permitsAreConserved` |
| `crc32_update_append` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `crc32Update` (`crc32KnownAnswerTest`), `corruptTrailerFails` |
| `gzip_header_magic_checked_first` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipHeaderDecision`, `corruptHeaderFailsEarly` |
| `gzip_header_accept_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipHeaderAccepted` / `decHeaderOk`, `corruptHeaderFailsEarly` |
| `gzip_first_magic_matches_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipFirstMagicMatches` / `decHeaderCorrupt(1)` |
| `gzip_second_magic_matches_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipSecondMagicMatches` / `decHeaderCorrupt(2)` |
| `gzip_flag_set_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipFlagSet` |
| `gzip_trailer_accept_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipTrailerDecision` / `decTrailerOk`, `corruptTrailerFails` |
| `gzip_checksum_matches_iff` | `crates/stream/kernel/specs/interface/io_inflate_contract.qnt` | `gzipChecksumMatches` / `decTrailerCorrupt` |
| `dictionary_slice_within_iff` | `crates/stream/kernel/specs/interface/io_compression_contract.qnt` | `dictionarySliceValid` |
| `dictionary_shape_unpaired_iff` | `crates/stream/kernel/specs/interface/io_compression_contract.qnt` | `dictionaryShape` / `configure`, `settingsWithinRange` |
| `zstd_window_log_zero_valid` | `crates/stream/kernel/specs/interface/io_compression_contract.qnt` | `zstdSettingsValid`, `settingsWithinRange` |
| `zstd_decompression_needs_positive_chunk` | `crates/stream/kernel/specs/interface/io_compression_contract.qnt` | `zstdDecompressionSettingsValid`, `settingsWithinRange` |
| `zstd_finish_completes_iff` | `crates/stream/kernel/specs/interface/io_zstd_decompression_contract.qnt` | `zstdFinishDecision` / `zUpstreamFinish`, `zstdCompletesOnFrameBoundary` |
| `zstd_finish_truncated_iff` | `crates/stream/kernel/specs/interface/io_zstd_decompression_contract.qnt` | `zstdFinishDecision` / `zUpstreamFinish`, `zstdTruncationOnlyInsideFrame` |
| `zstd_output_pending_iff` | `crates/stream/kernel/specs/interface/io_zstd_decompression_contract.qnt` | `zstdOutputPending` / `zDecompressStep`, `zstdCompletesOnFrameBoundary` |
| `compressed_output_push_iff` | `crates/stream/kernel/specs/interface/io_compression_contract.qnt` | `compressedOutputPushes` / `encPush`・`encPushEmpty`, `emptyOutputPullsUpstream` |
| `tls_drains_accepted_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `draining` / `userOutCancel`・`peerCloseNotify`・`transportInFinish`, `acceptedPlaintextDrainedBeforeClose` |
| `tls_flush_completes_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushCloseNotify`・`transportOutCancel`, `closeRecordsFlushedBeforeCompletion` |
| `tls_flush_wraps_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushNeedsWrap`・`flushCloseNotify`, `closeRecordsFlushedBeforeCompletion` |
| `tls_flush_waits_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushNeedsWrap`・`flushCloseNotify`, `closeRecordsFlushedBeforeCompletion` |
| `tls_flush_wrap_completes_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushed` / `flushCloseNotify`, `closeRecordsFlushedBeforeCompletion` |
| `tls_flush_wrap_awaits_close_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushed` / `flushCloseNotify`, `waitsBehindItsOwnClose` |
| `tls_flush_wrap_goes_on_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushNeedsWrap`, `closeRecordsFlushedBeforeCompletion` |
| `tls_flush_wrap_stuck_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushStuck`, `closeRecordsFlushedBeforeCompletion` |
| `tls_owes_flush_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `owesCloseNotify` / `flushCloseNotify`, `closeRecordsFlushedBeforeCompletion` |
| `tls_reads_records_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `deliverWhileOutboundClosed`・`readHeldRecord`・`discardPlaintext`, `waitTellsTheUserNothing` |
| `tls_transport_input_needs_bytes_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `holdRecord`・`readHeldRecord`, `truncationComesAfterTheRecords` |
| `tls_transport_input_depleted_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportInFinish`・`endInboundBeforeFlush`, `truncationComesAfterTheRecords` |
| `tls_record_complete_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `hasCompleteTlsRecord` / `deliverBeforeAPartialTail`, `truncationComesAfterTheRecords` |
| `tls_record_at_start_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `hasCompleteTlsRecord` / `deliverBeforeAPartialTail`, `truncationComesAfterTheRecords` |
| `tls_unwrap_leaves_incomplete_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `partialUnderflow`・`deliverBeforeAPartialTail`・`recordNeedsWrap`, `truncationComesAfterTheRecords` |
| `tls_unwrap_classifies` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `partialUnderflow`・`bufferOverflow`・`peerCloseNotify`, `truncationComesAfterTheRecords` |
| `tls_ends_inbound_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportInFinish`・`endInboundBeforeFlush`, `truncationComesAfterTheRecords` |
| `tls_complete_record_keeps_inbound_open` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportInFinish`・`recordNeedsWrap`, `truncationComesAfterTheRecords` |
| `tls_wraps_in_own_turn_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `flushCloseNotify`・`recordNeedsWrap` / `draining`, `acceptedPlaintextDrainedBeforeClose` |
| `tls_delivers_plaintext_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `discardPlaintext`, `waitTellsTheUserNothing` |
| `tls_plaintext_cancel_keeps_outbound_open_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `userCancelled` / `userOutCancel`, `acceptedPlaintextDrainedBeforeClose` |
| `tls_plaintext_cancel_flushes_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `userCancelled` / `userOutCancel`, `closeRecordsFlushedBeforeCompletion` |
| `tls_plaintext_cancel_completes_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `userCancelled` / `userOutCancel`, `waitsBehindItsOwnClose` |
| `tls_plaintext_cancel_waits_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `userCancelled` / `userOutCancel`, `waitsBehindItsOwnClose` |
| `tls_plaintext_cancel_keeps_transport_cancel_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `userCancelled` / `userOutCancel`, `truncationComesAfterTheRecords` |
| `tls_transport_cancel_waits_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportOutCancel`, `waitsBehindItsOwnClose` |
| `tls_transport_cancel_keeps_completed_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportOutCancel`, `closeRecordsFlushedBeforeCompletion` |
| `tls_transport_cancel_ends_session_iff` | `crates/stream/kernel/specs/impl/io_tls_impl.qnt` | `transportOutCancel`, `waitsBehindItsOwnClose` |
-/
import StreamDomain.Types
import StreamDomain.Funs

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain

abbrev PortState := port.port_state.PortState
abbrev PortPhase := port.port_phase.PortPhase
abbrev PortEvent := port.port_event.PortEvent
abbrev PortTransition := port.transitions.port_transition.PortTransition
abbrev PortProtocolError := port.port_protocol_error.PortProtocolError
abbrev BoundaryDemand := boundary.boundary_demand.BoundaryDemand
abbrev BoundaryDemandError := boundary.boundary_demand_error.BoundaryDemandError
abbrev InputBufferConfig := boundary.input_buffer_config.InputBufferConfig
abbrev InputBufferBudget := boundary.input_buffer_budget.InputBufferBudget
abbrev ShutdownCounter := lifecycle.shutdown_counter.ShutdownCounter
abbrev EmittingLifecycleState := lifecycle.emitting_lifecycle_state.EmittingLifecycleState
abbrev CancellationStrategyKind := lifecycle.cancellation_strategy_kind.CancellationStrategyKind
abbrev CancelCauseKind := lifecycle.cancel_cause_kind.CancelCauseKind
abbrev StageOutcome := lifecycle.stage_outcome.StageOutcome
abbrev PortChaseState := port.port_chase_state.PortChaseState
abbrev PortChaseTransition := port.transitions.port_chase_transition.PortChaseTransition
abbrev EventBudget := interpreter.event_budget.EventBudget
abbrev ChaseBudget := interpreter.chase_budget.ChaseBudget
abbrev SupervisionDirective := supervision.supervision_directive.SupervisionDirective
abbrev SupervisionOutcome := supervision.supervision_outcome.SupervisionOutcome
abbrev AttributeKind := attributes.attribute_kind.AttributeKind
abbrev AttributeEntry := attributes.attribute_entry.AttributeEntry
abbrev KeepKind := traversal.keep_kind.KeepKind
abbrev MatOpKind := traversal.mat_op_kind.MatOpKind
abbrev IslandCursor := traversal.island_cursor.IslandCursor
abbrev WireLocality := traversal.wire_locality.WireLocality
abbrev BufferAllocationKind := buffer.buffer_allocation_kind.BufferAllocationKind
abbrev ModuloRebase := buffer.modulo_rebase.ModuloRebase
abbrev RingBufferBounds := buffer.ring_buffer_bounds.RingBufferBounds
abbrev RecoverWithBudget := supervision.recover_with_budget.RecoverWithBudget
abbrev RecoverBudgetError := supervision.recover_budget_error.RecoverBudgetError
abbrev DelayedCancellation := lifecycle.delayed_cancellation.DelayedCancellation
abbrev FirstElementGate := lifecycle.first_element_gate.FirstElementGate
abbrev OverflowStrategyKind := buffering.overflow_strategy_kind.OverflowStrategyKind
abbrev BatchBudget := buffering.batch_budget.BatchBudget

-- ============================================================================
-- 1. Port protocol (`port_protocol.qnt`)
-- ============================================================================

/- Informal: case split on `s.phase` and boolean flags; `pull_in` returns `Ok`
only when `in_closed = false` and `phase = InReady`, moving to `Pulling`. -/
theorem pull_in_requires_open_in_ready (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.pull_in s = ok (.Ok tr)) :
    s.in_closed = false ∧ s.phase = .InReady ∧ tr.state.phase = .Pulling := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.pull_in,
      core.cmp.PartialEq.ne.trait_default,
      core.cmp.PartialEq.ne.default,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq,
      port.port_phase.PortPhase.read_discriminant] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl⟩)

/- Informal: case split on all 32 combinations of `PortState`; `push_out` returns `Ok`
only when `out_closed = false` and `phase = OutReady`. -/
theorem push_requires_out_ready (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.push_out s = ok (.Ok tr)) :
    s.phase = .OutReady ∧ s.out_closed = false := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.push_out,
      core.cmp.PartialEq.ne.trait_default,
      core.cmp.PartialEq.ne.default,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq,
      port.port_phase.PortPhase.read_discriminant] at h
  all_goals exact ⟨rfl, rfl⟩

/- Informal: case split on all 32 combinations of `PortState`; every successful `push_out`
uses up the demand (`phase = Pushing`), whether or not the inlet is cancelled, and only the
event for an open inlet is enqueued (`GraphStage.scala:872-893`). -/
theorem push_uses_demand_and_enqueues_iff_open (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.push_out s = ok (.Ok tr)) :
    tr.state = { s with phase := .Pushing } ∧ tr.enqueue = !s.in_closed ∧
      tr.closed_port = false := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.push_out,
      core.cmp.PartialEq.ne.trait_default,
      core.cmp.PartialEq.ne.default,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq,
      port.port_phase.PortPhase.read_discriminant] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl⟩)

/- Informal: a cancellation discards the ungrabbed element exactly while the upstream is open,
and keeps it once the upstream has completed or failed (`GraphInterpreter.scala:924-925`). -/
theorem cancel_discards_element_iff_upstream_open (s : PortState) :
    port.port_state.PortState.cancel_discards_element s ⦃ discards =>
      discards = true ↔ s.out_closed = false ⦄ := by
  cases s with | mk ph ic oc inf =>
  cases oc <;> simp [port.port_state.PortState.cancel_discards_element]

/- Informal: on all 32 states, the element is discarded exactly when the state after the cancel
still delivers `Cancel` to the upstream. So the decision agrees with `cancel_in`, also for a
second cancellation before the first one is delivered. -/
theorem cancel_discards_element_iff_cancel_reaches_upstream (s : PortState) :
    port.port_state.PortState.cancel_in s ⦃ tr =>
      port.port_state.PortState.cancel_discards_element s = ok true ↔
        port.port_state.PortState.decode_event tr.state = ok .Cancel ⦄ := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.cancel_in,
      port.port_state.PortState.cancel_discards_element,
      port.port_state.PortState.decode_event,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq]

/- Informal: case split on `PortState` with `in_closed = true`; `decode_event`
returns only `Cancel` or `NoEvent`, never `Push` or `PushThenClose`. -/
theorem decode_never_push_after_cancel (s : PortState) (hic : s.in_closed = true) :
    port.port_state.PortState.decode_event s ≠ ok .Push ∧
    port.port_state.PortState.decode_event s ≠ ok .PushThenClose := by
  cases s with | mk ph ic oc inf =>
  subst hic
  cases ph <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.decode_event,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq]

/- Informal: when `out_closed = true`, `phase = Pushing`, and `in_closed = false`,
`decode_event` evaluates directly to `PushThenClose`. -/
theorem decode_push_before_close (s : PortState)
    (hoc : s.out_closed = true) (hph : s.phase = .Pushing) (hic : s.in_closed = false) :
    port.port_state.PortState.decode_event s = ok .PushThenClose := by
  cases s with | mk ph ic oc inf =>
  subst hoc; subst hph; subst hic
  cases inf <;>
    simp [port.port_state.PortState.decode_event,
      port.port_phase.PortPhase.Insts.CoreCmpPartialEqPortPhase.eq]

/- Informal: `fail_out` always sets `out_closed = true` on all 32 states. -/
theorem fail_sets_out_closed (s : PortState) (tr : PortTransition)
    (h : port.port_state.PortState.fail_out s = ok tr) :
    tr.state.out_closed = true := by
  cases s with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_state.PortState.fail_out] at h
  all_goals (subst h; rfl)

-- ============================================================================
-- 2. Boundary demand and input buffer (`boundary_demand.qnt`)
-- ============================================================================

/- Informal: when `elements < 1`, `add_saturating` returns `Err NonPositiveRequest`. -/
theorem non_positive_request_rejected (d : BoundaryDemand) (elements : I64)
    (h : elements.val < 1) :
    boundary.boundary_demand.BoundaryDemand.add_saturating d elements =
      ok (.Err .NonPositiveRequest) := by
  unfold boundary.boundary_demand.BoundaryDemand.add_saturating
  have hlt : elements < 1#i64 := by scalar_tac
  simp [hlt]

/- Informal: when `0 ≤ d.remaining` and `1 ≤ elements`, `add_saturating` succeeds
without overflow and returns `Ok next` with `d.remaining ≤ next.remaining ≤ I64.max`. -/
theorem saturating_demand_bounds (d : BoundaryDemand) (elements : I64)
    (hd : 0 ≤ d.remaining.val) (he : 1 ≤ elements.val) :
    boundary.boundary_demand.BoundaryDemand.add_saturating d elements ⦃ r =>
      match r with
      | .Ok next => d.remaining.val ≤ next.remaining.val ∧ next.remaining.val ≤ I64.max
      | .Err _ => False ⦄ := by
  unfold boundary.boundary_demand.BoundaryDemand.add_saturating
  have hnotlt : ¬ (elements < 1#i64) := by scalar_tac
  have hm : (core.num.I64.MAX).val = I64.max := by
    simp [core.num.I64.MAX, I64.max_eq]; decide
  simp only [hnotlt, ↓reduceIte]
  step as ⟨ diff, hdiff ⟩
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · step as ⟨ sum, hsum ⟩
    constructor <;> scalar_tac

/- Informal: when `d.remaining > 0`, `consume_one` returns `some next` with `next.remaining = d.remaining - 1`. -/
theorem consume_demand_decrements_positive (d : BoundaryDemand) (hd : 0 < d.remaining.val) :
    boundary.boundary_demand.BoundaryDemand.consume_one d ⦃ r =>
      match r with
      | some next => next.remaining.val = d.remaining.val - 1
      | none => False ⦄ := by
  unfold boundary.boundary_demand.BoundaryDemand.consume_one
  have hgt : d.remaining > 0#i64 := by scalar_tac
  simp only [hgt, ↓reduceIte]
  step as ⟨ dec, hdec ⟩
  scalar_tac

/- Informal: when `d.remaining ≤ 0`, `consume_one` returns `none`. -/
theorem consume_demand_zero_is_none (d : BoundaryDemand) (hd : d.remaining.val ≤ 0) :
    boundary.boundary_demand.BoundaryDemand.consume_one d = ok none := by
  unfold boundary.boundary_demand.BoundaryDemand.consume_one
  have hnotgt : ¬ (d.remaining > 0#i64) := by scalar_tac
  simp [hnotgt]

/- Informal: for any `size > 0`, `request_batch_size size` is in `[1, size]`. -/
theorem batch_size_bounds (size : U32) (hpos : 0 < size.val) :
    boundary.input_buffer_config.InputBufferConfig.request_batch_size size ⦃ b =>
      1 ≤ b.val ∧ b.val ≤ size.val ⦄ := by
  unfold boundary.input_buffer_config.InputBufferConfig.request_batch_size
  step as ⟨ half, hhalf ⟩
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac

/- Informal: `on_next` preserves `buffered + in_flight ≤ capacity` because it increments
`buffered` by 1 and decrements `in_flight` by 1. -/
theorem on_next_preserves_budget (b : InputBufferBudget)
    (hinv : b.buffered.val + b.in_flight.val ≤ b.capacity.val) :
    boundary.input_buffer_budget.InputBufferBudget.on_next b ⦃ res =>
      match res with
      | some next => next.buffered.val + next.in_flight.val ≤ next.capacity.val
      | none => True ⦄ := by
  unfold boundary.input_buffer_budget.InputBufferBudget.on_next
  split
  · simp only [WP.spec_ok]
  · split
    · simp only [WP.spec_ok]
    · split
      · simp only [WP.spec_ok]
      · step as ⟨ b1, hb1 ⟩
        step as ⟨ inf1, hinf1 ⟩
        scalar_tac

-- ============================================================================
-- 3. Stage shutdown counter and cancellation strategy (`stage_lifecycle.qnt`)
-- ============================================================================

/- Informal: when `keep_going = true`, `is_completed` is `false`. -/
theorem not_completed_while_keep_going (c : ShutdownCounter) (hkg : c.keep_going = true) :
    lifecycle.shutdown_counter.ShutdownCounter.is_completed c = ok false := by
  cases c with | mk ap kg =>
  subst hkg
  unfold lifecycle.shutdown_counter.ShutdownCounter.is_completed
  by_cases h0 : ap = 0#u32 <;> simp [h0]

/- Informal: `set_keep_going false` on a counter where `keep_going = false`
leaves the counter unchanged and does not trigger finalization (`GraphInterpreter.scala:849-856`). -/
theorem disable_keep_going_triggers_only_when_was_set (c : ShutdownCounter)
    (hkg : c.keep_going = false) :
    lifecycle.shutdown_counter.ShutdownCounter.set_keep_going c false = ok (c, false) := by
  cases c with | mk ap kg =>
  subst hkg
  rfl

/- Informal: `CompleteStage` always resolves to `Complete`. -/
theorem complete_strategy_never_fails (cause : CancelCauseKind) :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .CompleteStage cause =
      ok .Complete := by
  rfl

/- Informal: `FailStage` always resolves to `Fail`. -/
theorem fail_strategy_always_fails (cause : CancelCauseKind) :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .FailStage cause =
      ok .Fail := by
  rfl

/- Informal: `PropagateFailure` maps normal cancel causes to `Complete` and `Failure` to `Fail`. -/
theorem propagate_failure_distinguishes_normal_cancel :
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .NoMoreElementsNeeded = ok .Complete ∧
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .StageWasCompleted = ok .Complete ∧
    lifecycle.cancellation_strategy_kind.CancellationStrategyKind.resolve .PropagateFailure .Failure = ok .Fail := by
  exact ⟨rfl, rfl, rfl⟩

-- ============================================================================
-- 4. Stage 2 port chasing (`port_protocol.qnt`, #1886)
-- ============================================================================

/- Informal: completing an outlet while `chased_push = true` always aborts chasing
and requests ordinary queue re-enqueue (`GraphInterpreter.scala:890-892`). -/
theorem complete_aborts_chased_push (s : PortChaseState) (tr : PortChaseTransition)
    (hcp : s.chased_push = true)
    (h : port.port_chase_state.PortChaseState.complete_out_with_chase s = ok tr) :
    tr.state.chased_push = false ∧ tr.enqueue = true := by
  cases s with | mk p cp cl =>
  subst hcp
  cases p with | mk ph ic oc inf =>
  cases ph <;> cases ic <;> cases oc <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.complete_out_with_chase,
      port.port_state.PortState.complete_out] at h
  all_goals (subst h; exact ⟨rfl, rfl⟩)

/- Informal: failing an outlet while `chased_push = true` and `in_closed = false`
always aborts chasing, re-enqueues, and marks `out_closed = true` and `in_failed = true`
(`GraphInterpreter.scala:900-917`). -/
theorem fail_aborts_chased_push (s : PortChaseState) (tr : PortChaseTransition)
    (hcp : s.chased_push = true) (hic : s.port.in_closed = false) (hoc : s.port.out_closed = false)
    (h : port.port_chase_state.PortChaseState.fail_out_with_chase s = ok tr) :
    tr.state.chased_push = false ∧ tr.enqueue = true ∧
      tr.state.port.out_closed = true ∧ tr.state.port.in_failed = true := by
  cases s with | mk p cp cl =>
  cases p with | mk ph ic oc inf =>
  simp at hcp hic hoc
  subst hcp; subst hic; subst hoc
  cases ph <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.fail_out_with_chase,
      port.port_state.PortState.fail_out] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl, rfl⟩)

/- Informal: canceling an inlet while `chased_pull = true` and `out_closed = false`
always aborts chasing, re-enqueues, and marks `in_closed = true`
(`GraphInterpreter.scala:920-935`). -/
theorem cancel_aborts_chased_pull (s : PortChaseState) (tr : PortChaseTransition)
    (hcl : s.chased_pull = true) (hoc : s.port.out_closed = false)
    (h : port.port_chase_state.PortChaseState.cancel_in_with_chase s = ok tr) :
    tr.state.chased_pull = false ∧ tr.enqueue = true ∧ tr.state.port.in_closed = true := by
  cases s with | mk p cp cl =>
  cases p with | mk ph ic oc inf =>
  simp at hcl hoc
  subst hcl; subst hoc
  cases ph <;> cases ic <;> cases inf <;>
    simp [port.port_chase_state.PortChaseState.cancel_in_with_chase,
      port.port_state.PortState.cancel_in] at h
  all_goals (subst h; exact ⟨rfl, rfl, rfl⟩)

-- ============================================================================
-- 5. Stage 2 eventLimit and ChaseLimit budgets (`graph_interpreter.qnt`, #1886)
-- ============================================================================

/- Informal: `consume_one` succeeds only when `processed < limit` and preserves
`next.processed ≤ next.limit`. -/
theorem consume_never_exceeds_limit (b : EventBudget) :
    interpreter.event_budget.EventBudget.consume_one b ⦃ r =>
      match r with
      | some next => next.processed.val ≤ next.limit.val
      | none => True ⦄ := by
  unfold interpreter.event_budget.EventBudget.consume_one
  split
  · step as ⟨ inc, hinc ⟩
    scalar_tac
  · simp only [WP.spec_ok]

/- Informal: `ChaseBudget.new` initializes `remaining` to `min(chase_limit, events_remaining)`,
so `remaining ≤ chase_limit` and `remaining ≤ events_remaining`. -/
theorem chase_budget_bounded_by_both (chase_limit events_remaining : U32) :
    interpreter.chase_budget.ChaseBudget.new chase_limit events_remaining ⦃ b =>
      b.remaining.val ≤ chase_limit.val ∧ b.remaining.val ≤ events_remaining.val ⦄ := by
  unfold interpreter.chase_budget.ChaseBudget.new
  split
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac
  · simp only [WP.spec_ok]
    constructor <;> scalar_tac

/- Informal: when `chase_limit = 0` (fuzzing mode), `try_consume` always returns `none`. -/
theorem fuzzing_zero_chase_never_consumes (events_remaining : U32) :
    (do
      let b ← interpreter.chase_budget.ChaseBudget.new 0#u32 events_remaining
      interpreter.chase_budget.ChaseBudget.try_consume b) = ok none := by
  unfold interpreter.chase_budget.ChaseBudget.new
  have hle : 0#u32 ≤ events_remaining := by scalar_tac
  simp [hle, interpreter.chase_budget.ChaseBudget.try_consume]

-- ============================================================================
-- 6. Stage 2 EmittingCompletion lifecycle (`stage_lifecycle.qnt`, #1886)
-- ============================================================================

/- Informal: `on_complete_stage` while `pending_emit = true` defers output closure. -/
theorem complete_defers_while_emitting (s : EmittingLifecycleState) (hpe : s.pending_emit = true) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_complete_stage s =
      ok { pending_emit := true, deferred_complete := true, out_closed := false, out_failed := s.out_failed } := by
  cases s with | mk pe dc oc of_ =>
  simp at hpe; subst hpe
  rfl

/- Informal: `on_flush_emit` when both `pending_emit = true` and `deferred_complete = true`
clears pending emission and closes the outlet. -/
theorem flush_closes_when_deferred (s : EmittingLifecycleState)
    (hpe : s.pending_emit = true) (hdc : s.deferred_complete = true) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_flush_emit s =
      ok { pending_emit := false, deferred_complete := false, out_closed := true, out_failed := s.out_failed } := by
  cases s with | mk pe dc oc of_ =>
  simp at hpe hdc; subst hpe; subst hdc
  rfl

/- Informal: `on_fail_stage` always aborts pending emission and closes the outlet as failed
when it was not yet closed. -/
theorem fail_aborts_emitting (s : EmittingLifecycleState) (hoc : s.out_closed = false) :
    lifecycle.emitting_lifecycle_state.EmittingLifecycleState.on_fail_stage s =
      ok { pending_emit := false, deferred_complete := false, out_closed := true, out_failed := true } := by
  cases s with | mk pe dc oc of_ =>
  simp at hoc; subst hoc
  rfl

-- ============================================================================
-- 7. Stage 2 supervision outcome resolution (`graph_interpreter.qnt`, #1886)
-- ============================================================================

/- Informal: `Resume` resolves to `DropAndPull`, `Restart` to `ResetAndPull`, `Stop` to `FailStage`. -/
theorem resume_keeps_stage_open :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Resume = ok .DropAndPull := rfl

theorem restart_resets_and_keeps_open :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Restart = ok .ResetAndPull := rfl

theorem stop_fails_stage :
    supervision.supervision_outcome.SupervisionOutcome.resolve .Stop = ok .FailStage := rfl

-- ============================================================================
-- 8. Stage 3 Attributes priority resolution (`attributes_resolution.qnt`, #1888)
-- ============================================================================

private lemma attr_kind_eq_self (a : AttributeKind) :
    attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq a a = ok true := by
  cases a <;>
    simp [attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq,
      attributes.attribute_kind.AttributeKind.read_discriminant]

private lemma attr_kind_eq_true_iff (a b : AttributeKind) :
    attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq a b = ok true ↔ a = b := by
  cases a <;> cases b <;>
    simp [attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq,
      attributes.attribute_kind.AttributeKind.read_discriminant]

private lemma attr_kind_eq_false_iff (a b : AttributeKind) :
    attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq a b = ok false ↔ a ≠ b := by
  cases a <;> cases b <;>
    simp [attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq,
      attributes.attribute_kind.AttributeKind.read_discriminant]

/- Informal: when the head entry of `entries` matches `kind`, `resolve_most_specific`
returns `some head.value_id` on the first iteration (`Attributes.scala:126-145`). -/
theorem most_specific_picks_head_match
    (entries : Slice AttributeEntry) (head : AttributeEntry) (tail : List AttributeEntry)
    (kind : AttributeKind)
    (hlist : entries.val = head :: tail)
    (hkind : head.kind = kind) :
    attributes.attribute_lookup.AttributeLookup.resolve_most_specific entries kind =
      ok (some head.value_id) := by
  unfold attributes.attribute_lookup.AttributeLookup.resolve_most_specific
  unfold attributes.attribute_lookup.AttributeLookup.resolve_most_specific_loop
  have hlen : 0 < entries.val.length := by simp [hlist]
  have hlt : 0#usize < Slice.len entries := by scalar_tac
  have hidx : Slice.index_usize entries 0#usize = ok head := by
    simp [Slice.index_usize, hlist]
  simp [hlt, hidx, hkind, attr_kind_eq_self]

deriving instance DecidableEq for attributes.attribute_kind.AttributeKind

/- Informal: from index `i`, the lookup loop returns the `value_id` of the first entry at or after
`i` whose kind is `kind`, or `none`; induction on the number of entries left. -/
private theorem most_specific_loop_spec (entries : Slice AttributeEntry) (kind : AttributeKind) :
    ∀ (k : Nat) (i : Usize),
      i.val + k = entries.val.length →
      attributes.attribute_lookup.AttributeLookup.resolve_most_specific_loop entries kind i ⦃ r =>
        r = ((entries.val.drop i.val).find? (fun e => decide (e.kind = kind))).map (·.value_id) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi
    unfold attributes.attribute_lookup.AttributeLookup.resolve_most_specific_loop
    have hnotlt : ¬ (i < Slice.len entries) := by scalar_tac
    have hdrop : entries.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp only [hnotlt, ↓reduceIte, WP.spec_ok]
    simp [hdrop]
  | succ k ih =>
    intro i hi
    unfold attributes.attribute_lookup.AttributeLookup.resolve_most_specific_loop
    have hlt : i < Slice.len entries := by scalar_tac
    have hlt_nat : i.val < entries.val.length := by scalar_tac
    have hidx : Slice.index_usize entries i = ok (entries.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    have hdrop : entries.val.drop i.val = entries.val[i.val]'hlt_nat :: entries.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hlt_nat
    simp [hlt, hidx]
    by_cases h1 : (entries.val[i.val]'hlt_nat).kind = kind
    · have heq : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
          (entries.val[i.val]'hlt_nat).kind kind = ok true :=
        (attr_kind_eq_true_iff _ _).mpr h1
      rw [hdrop, List.find?_cons_of_pos (p := fun (e : AttributeEntry) => decide (e.kind = kind)) (by simpa using h1)]
      simp [heq]
    · have hne : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
          (entries.val[i.val]'hlt_nat).kind kind = ok false :=
        (attr_kind_eq_false_iff _ _).mpr h1
      simp [hne]
      step as ⟨ i2, hi2 ⟩
      have hi2_k : i2.val + k = entries.val.length := by scalar_tac
      have hi2_v : i2.val = i.val + 1 := by scalar_tac
      have hrec := ih i2 hi2_k
      eapply WP.spec_mono hrec
      intro r hr
      rw [hr, hdrop, List.find?_cons_of_neg (p := fun (e : AttributeEntry) => decide (e.kind = kind)) (by simpa using h1), hi2_v]

/- Informal: resolving a most-specific-first list built as `front ++ back` (an inner layer
stacked over an outer one with `Attributes::and`) returns the first match in `front`, and falls
back to the first match in `back` only when `front` has none. Translates `concatLookupPrefersFront`
and the layered `mostSpecific` of `subgraph_attributes.qnt` (`Attributes.scala:126-145,179-192`). -/
theorem most_specific_concat_prefers_front
    (entries : Slice AttributeEntry) (front back : List AttributeEntry) (kind : AttributeKind)
    (hlist : entries.val = front ++ back) :
    attributes.attribute_lookup.AttributeLookup.resolve_most_specific entries kind ⦃ r =>
      r = ((front.find? (fun e => decide (e.kind = kind))).or
        (back.find? (fun e => decide (e.kind = kind)))).map (·.value_id) ⦄ := by
  unfold attributes.attribute_lookup.AttributeLookup.resolve_most_specific
  have h := most_specific_loop_spec entries kind entries.val.length 0#usize (by simp)
  eapply WP.spec_mono h
  intro r hr
  rw [hr, hlist]
  simp [List.find?_append]

/- Informal: when the last entry of `entries` matches `kind`, `resolve_least_specific`
returns `some last.value_id` on the first backward iteration (`Attributes.scala:331-347`). -/
theorem least_specific_picks_tail_match
    (entries : Slice AttributeEntry) (init_part : List AttributeEntry) (last : AttributeEntry)
    (kind : AttributeKind)
    (hlist : entries.val = init_part ++ [last])
    (hkind : last.kind = kind) :
    attributes.attribute_lookup.AttributeLookup.resolve_least_specific entries kind ⦃ r =>
      r = some last.value_id ⦄ := by
  unfold attributes.attribute_lookup.AttributeLookup.resolve_least_specific
  unfold attributes.attribute_lookup.AttributeLookup.resolve_least_specific_loop
  have hlen : entries.val.length = init_part.length + 1 := by simp [hlist]
  have hgt : Slice.len entries > 0#usize := by scalar_tac
  simp only [hgt, ↓reduceIte]
  step as ⟨ i1, hi1 ⟩
  have hi1_val : i1.val = init_part.length := by scalar_tac
  have hidx : Slice.index_usize entries i1 = ok last := by
    simp [Slice.index_usize, hlist, hi1_val]
  simp [hidx, hkind, attr_kind_eq_self]

private theorem is_async_loop_spec (entries : Slice AttributeEntry) :
    ∀ (k : Nat) (i : Usize),
      i.val + k = entries.val.length →
      attributes.attribute_lookup.AttributeLookup.is_async_loop entries i ⦃ b =>
        b = true ↔ ∃ (j : Nat) (hj : j < entries.val.length), i.val ≤ j ∧
          ((entries.val[j]'hj).kind = .AsyncBoundary ∨ (entries.val[j]'hj).kind = .Dispatcher) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi
    unfold attributes.attribute_lookup.AttributeLookup.is_async_loop
    have hnotlt : ¬ (i < Slice.len entries) := by scalar_tac
    simp only [hnotlt, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h; cases h
    · rintro ⟨j, hj2, hj1, _⟩; omega
  | succ k ih =>
    intro i hi
    unfold attributes.attribute_lookup.AttributeLookup.is_async_loop
    have hlt : i < Slice.len entries := by scalar_tac
    have hlt_nat : i.val < entries.val.length := by omega
    have hidx : Slice.index_usize entries i = ok (entries.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp [hlt, hidx]
    by_cases h1 : (entries.val[i.val]'hlt_nat).kind = .AsyncBoundary
    · have heq1 : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
          (entries.val[i.val]'hlt_nat).kind .AsyncBoundary = ok true :=
        (attr_kind_eq_true_iff _ _).mpr h1
      simp [heq1]
      exact ⟨i.val, Nat.le_refl _, hlt_nat, Or.inl h1⟩
    · have hne1 : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
          (entries.val[i.val]'hlt_nat).kind .AsyncBoundary = ok false :=
        (attr_kind_eq_false_iff _ _).mpr h1
      simp [hne1]
      by_cases h2 : (entries.val[i.val]'hlt_nat).kind = .Dispatcher
      · have heq2 : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
            (entries.val[i.val]'hlt_nat).kind .Dispatcher = ok true :=
          (attr_kind_eq_true_iff _ _).mpr h2
        simp [heq2]
        exact ⟨i.val, Nat.le_refl _, hlt_nat, Or.inr h2⟩
      · have hne2 : attributes.attribute_kind.AttributeKind.Insts.CoreCmpPartialEqAttributeKind.eq
            (entries.val[i.val]'hlt_nat).kind .Dispatcher = ok false :=
          (attr_kind_eq_false_iff _ _).mpr h2
        simp [hne2]
        step as ⟨ i2, hi2 ⟩
        have hi2_k : i2.val + k = entries.val.length := by scalar_tac
        have hrec := ih i2 hi2_k
        eapply WP.spec_mono hrec
        intro b hb
        rw [hb]
        constructor
        · rintro ⟨j, hj2, hj1, hj3⟩
          exact ⟨j, by omega, hj2, hj3⟩
        · rintro ⟨j, hj1, hj2, hj3⟩
          by_cases hji : j = i.val
          · subst hji
            rcases hj3 with ha | hd
            · exact absurd ha h1
            · exact absurd hd h2
          · exact ⟨j, hj2, by omega, hj3⟩

/- Informal: `is_async` returns `true` iff some entry in `entries` has kind
`AsyncBoundary` or `Dispatcher` (`Attributes.scala:86-92`). -/
theorem is_async_iff_boundary_or_dispatcher (entries : Slice AttributeEntry) :
    attributes.attribute_lookup.AttributeLookup.is_async entries ⦃ b =>
      b = true ↔ ∃ (j : Nat) (hj : j < entries.val.length),
        ((entries.val[j]'hj).kind = .AsyncBoundary ∨ (entries.val[j]'hj).kind = .Dispatcher) ⦄ := by
  unfold attributes.attribute_lookup.AttributeLookup.is_async
  have h := is_async_loop_spec entries entries.val.length 0#usize (by simp)
  eapply WP.spec_mono h
  intro b hb
  rw [hb]
  constructor
  · rintro ⟨j, hj2, _, hj3⟩; exact ⟨j, hj2, hj3⟩
  · rintro ⟨j, hj2, hj3⟩; exact ⟨j, hj2, Nat.zero_le _, hj3⟩

/- Informal: an empty attribute slice is never async (`Attributes.scala:86-92`). -/
theorem empty_attributes_not_async (entries : Slice AttributeEntry) (hempty : entries.val = []) :
    attributes.attribute_lookup.AttributeLookup.is_async entries = ok false := by
  unfold attributes.attribute_lookup.AttributeLookup.is_async
  unfold attributes.attribute_lookup.AttributeLookup.is_async_loop
  have hnotlt : ¬ (0#usize < Slice.len entries) := by
    have hlen : entries.val.length = 0 := by simp [hempty]
    scalar_tac
  simp [hnotlt]

-- ============================================================================
-- 9. Stage 3 Traversal stack deltas & island cursor (`traversal_builder.qnt`,
--    `async_island_boundary.qnt`, #1888)
-- ============================================================================

/- Informal: all four `KeepKind` variants reduce a stack of depth `≥ 2` by 1
(`TraversalBuilder.scala:739-748`). -/
theorem keep_plans_reduce_two_values_to_one (depth : U32) (kind : KeepKind)
    (hge : 2 ≤ depth.val) :
    traversal.keep_plan.KeepPlan.linear_stack_effect depth kind ⦃ r =>
      ∃ d, r = some d ∧ d.val + 1 = depth.val ⦄ := by
  cases kind <;>
    unfold traversal.keep_plan.KeepPlan.linear_stack_effect <;>
    have hnotlt : ¬ (depth < 2#u32) := by scalar_tac
  all_goals simp only [hnotlt, ↓reduceIte]
  · -- Left
    unfold traversal.mat_stack_delta.MatStackDelta.apply_delta
    have hgt : depth > 0#u32 := by scalar_tac
    simp only [hgt, ↓reduceIte]
    step as ⟨ d, hd ⟩
    exact ⟨d, rfl, by omega⟩
  · -- Right
    unfold traversal.mat_stack_delta.MatStackDelta.apply_delta
    have hge2 : depth ≥ 2#u32 := by scalar_tac
    simp only [hge2, ↓reduceIte]
    step as ⟨ d, hd ⟩
    exact ⟨d, rfl, by omega⟩
  · -- Both
    unfold traversal.mat_stack_delta.MatStackDelta.apply_delta
    have hge2 : depth ≥ 2#u32 := by scalar_tac
    simp only [hge2, ↓reduceIte]
    step as ⟨ d, hd ⟩
    exact ⟨d, rfl, by omega⟩
  · -- None: Pop, Pop, PushNotUsed
    unfold traversal.mat_stack_delta.MatStackDelta.apply_delta
    have hgt : depth > 0#u32 := by scalar_tac
    simp only [hgt, ↓reduceIte]
    step as ⟨ d1, hd1 ⟩
    have hgt1 : d1 > 0#u32 := by scalar_tac
    simp only [hgt1, ↓reduceIte]
    step as ⟨ d2, hd2 ⟩
    have hspec := U32.checked_add_bv_spec d2 1#u32
    cases hadd : U32.checked_add d2 1#u32 with
    | none => rw [hadd] at hspec; scalar_tac
    | some d3 =>
      rw [hadd] at hspec
      simp
      scalar_tac

/- Informal: `Transform` preserves stack depth whenever `depth > 0`
(`PhasedFusingActorMaterializer.scala:556-560`). -/
theorem transform_preserves_stack_depth (depth : U32) (hpos : 0 < depth.val) :
    traversal.mat_stack_delta.MatStackDelta.apply_delta depth .Transform = ok (some depth) := by
  unfold traversal.mat_stack_delta.MatStackDelta.apply_delta
  have hgt : depth > 0#u32 := by scalar_tac
  simp [hgt]

/- Informal: `Pop` on an empty stack returns `none` (`PhasedFusingActorMaterializer.scala:544`). -/
theorem pop_on_empty_stack_rejected :
    traversal.mat_stack_delta.MatStackDelta.apply_delta 0#u32 .Pop = ok none := by
  rfl

/- Informal: advancing `global_offset` by 1 within the same island advances `local_in_slot` by 1
(`PhasedFusingActorMaterializer.scala:278`). -/
theorem local_in_slot_monotonic_after_step (c : IslandCursor) (g : U32)
    (hge : c.global_base.val + c.skipped_slots.val ≤ g.val)
    (hbound : g.val + 1 ≤ U32.max) :
    (do
      let s0 ← traversal.island_cursor.IslandCursor.local_in_slot c g
      let g1 ← g + 1#u32
      let s1 ← traversal.island_cursor.IslandCursor.local_in_slot c g1
      ok (s0, s1)) ⦃ p =>
      ∃ a b, p = (some a, some b) ∧ b.val = a.val + 1 ⦄ := by
  unfold traversal.island_cursor.IslandCursor.local_in_slot
  have hs1 := U32.checked_sub_bv_spec g c.global_base
  cases hsub1 : U32.checked_sub g c.global_base with
  | none => rw [hsub1] at hs1; omega
  | some d0 =>
    rw [hsub1] at hs1
    have hs2 := U32.checked_sub_bv_spec d0 c.skipped_slots
    cases hsub2 : U32.checked_sub d0 c.skipped_slots with
    | none => rw [hsub2] at hs2; omega
    | some a =>
      rw [hsub2] at hs2
      simp [hsub2, lift]
      step as ⟨ g1, hg1 ⟩
      have hs3 := U32.checked_sub_bv_spec g1 c.global_base
      cases hsub3 : U32.checked_sub g1 c.global_base with
      | none => rw [hsub3] at hs3; omega
      | some d1 =>
        rw [hsub3] at hs3
        have hs4 := U32.checked_sub_bv_spec d1 c.skipped_slots
        cases hsub4 : U32.checked_sub d1 c.skipped_slots with
        | none => rw [hsub4] at hs4; omega
        | some b =>
          rw [hsub4] at hs4
          simp [hsub4]
          omega

/- Informal: exiting a child island that consumed `child_consumed` slots preserves the parent's
next local slot when `global_offset` has advanced by `child_consumed`
(`PhasedFusingActorMaterializer.scala:260-278`). -/
theorem exit_island_preserves_parent_next_local_slot
    (parent : IslandCursor) (g child_consumed : U32)
    (hge : parent.global_base.val + parent.skipped_slots.val ≤ g.val)
    (hskip : parent.skipped_slots.val + child_consumed.val ≤ U32.max)
    (hg : g.val + child_consumed.val ≤ U32.max) :
    (do
      let before ← traversal.island_cursor.IslandCursor.local_in_slot parent g
      let next_parent ← traversal.island_cursor.IslandCursor.exit_to_parent parent child_consumed
      let g_after ← g + child_consumed
      match next_parent with
      | some p =>
        let after ← traversal.island_cursor.IslandCursor.local_in_slot p g_after
        ok (before, after)
      | none => ok (before, none)) ⦃ pair =>
      ∃ slot, pair = (some slot, some slot) ⦄ := by
  unfold traversal.island_cursor.IslandCursor.local_in_slot
  unfold traversal.island_cursor.IslandCursor.exit_to_parent
  have hs1 := U32.checked_sub_bv_spec g parent.global_base
  cases hsub1 : U32.checked_sub g parent.global_base with
  | none => rw [hsub1] at hs1; omega
  | some d0 =>
    rw [hsub1] at hs1
    have hs2 := U32.checked_sub_bv_spec d0 parent.skipped_slots
    cases hsub2 : U32.checked_sub d0 parent.skipped_slots with
    | none => rw [hsub2] at hs2; omega
    | some a =>
      rw [hsub2] at hs2
      have ha1 := U32.checked_add_bv_spec parent.skipped_slots child_consumed
      cases hadd1 : U32.checked_add parent.skipped_slots child_consumed with
      | none => rw [hadd1] at ha1; omega
      | some sk =>
        rw [hadd1] at ha1
        simp [hsub2, lift]
        step as ⟨ ga, hga ⟩
        have hs3 := U32.checked_sub_bv_spec ga parent.global_base
        cases hsub3 : U32.checked_sub ga parent.global_base with
        | none => rw [hsub3] at hs3; omega
        | some d1 =>
          rw [hsub3] at hs3
          have hs4 := U32.checked_sub_bv_spec d1 sk
          cases hsub4 : U32.checked_sub d1 sk with
          | none => rw [hsub4] at hs4; omega
          | some b =>
            rw [hsub4] at hs4
            simp [hsub4]
            scalar_tac

/- Informal: `WireLocality.classify` returns `SameIslandFused` iff `src_island = dst_island`
(`PhasedFusingActorMaterializer.scala:332-405`). -/
theorem wire_locality_iff_same_island (src_island dst_island : U32) :
    (traversal.wire_locality.WireLocality.classify src_island dst_island = ok .SameIslandFused ↔
      src_island = dst_island) ∧
    (traversal.wire_locality.WireLocality.classify src_island dst_island = ok .CrossIslandBoundary ↔
      src_island ≠ dst_island) := by
  unfold traversal.wire_locality.WireLocality.classify
  by_cases h : src_island = dst_island <;> simp [h]

-- ============================================================================
-- 10. Stage 3 Buffer selection, modulo rebase, and ring bounds
--     (`fanout_ring_buffer.qnt`, #1888)
-- ============================================================================

/- Informal: `BufferSelection.select` rejects `size = 0` (`Buffers.scala:67-70`). -/
theorem buffer_selection_rejects_zero (max_fixed : U32) :
    buffer.buffer_selection.BufferSelection.select 0#u32 max_fixed = ok none := by
  rfl

/- Informal: when `0 < size` and either `size < 128` or `size < max_fixed`,
`BufferSelection.select` selects a fixed-size buffer (`PowerOfTwoFixed` or `ModuloFixed`)
(`Buffers.scala:42-51`). -/
theorem buffer_selection_small_uses_fixed (size max_fixed : U32)
    (hpos : 0 < size.val)
    (hsmall : size.val < 128 ∨ size.val < max_fixed.val) :
    buffer.buffer_selection.BufferSelection.select size max_fixed ⦃ r =>
      r = some .PowerOfTwoFixed ∨ r = some .ModuloFixed ⦄ := by
  unfold buffer.buffer_selection.BufferSelection.select
  have hne : size ≠ 0#u32 := by scalar_tac
  simp only [hne, ↓reduceIte]
  by_cases h1 : size < buffer.buffer_selection.BufferSelection.FIXED_QUEUE_SIZE
  · simp only [h1, ↓reduceIte]
    step as ⟨ sm1, hsm1 ⟩
    step as ⟨ mask, hmask ⟩
    split <;> simp
  · have h2 : size < max_fixed := by
      have hge128 : 128 ≤ size.val := by
        have hfix : buffer.buffer_selection.BufferSelection.FIXED_QUEUE_SIZE.val = 128 := by
          simp [buffer.buffer_selection.BufferSelection.FIXED_QUEUE_SIZE]
        scalar_tac
      rcases hsmall with hs | hm
      · omega
      · scalar_tac
    simp only [h1, h2, ↓reduceIte]
    step as ⟨ sm1, hsm1 ⟩
    step as ⟨ mask, hmask ⟩
    split <;> simp

/- Informal: `ModuloRebase.compute_shift` + `rebase_indices` preserves both
`write_idx - read_idx` and residues modulo `capacity` (`Buffers.scala:129-143`). -/
theorem modulo_rebase_preserves_used_and_residue
    (threshold capacity read_idx write_idx : U64)
    (hcap : 0 < capacity.val)
    (hshift_le : threshold.val - threshold.val % capacity.val ≤ read_idx.val)
    (horder : read_idx.val ≤ write_idx.val) :
    (do
      let shift_opt ← buffer.modulo_rebase.ModuloRebase.compute_shift threshold capacity
      match shift_opt with
      | some shift => buffer.modulo_rebase.ModuloRebase.rebase_indices read_idx write_idx shift
      | none => ok none) ⦃ r =>
      ∃ rb, r = some rb ∧
        rb.write_idx.val - rb.read_idx.val = write_idx.val - read_idx.val ∧
        rb.read_idx.val % capacity.val = read_idx.val % capacity.val ∧
        rb.write_idx.val % capacity.val = write_idx.val % capacity.val ⦄ := by
  unfold buffer.modulo_rebase.ModuloRebase.compute_shift
  have hcap_ne : capacity ≠ 0#u64 := by scalar_tac
  simp only [hcap_ne, ↓reduceIte]
  step as ⟨ rem, hrem ⟩
  have hrem_le : rem.val ≤ threshold.val := by
    rw [hrem]
    exact Nat.mod_le _ _
  step as ⟨ shift, hshift ⟩
  unfold buffer.modulo_rebase.ModuloRebase.rebase_indices
  have h1 : ¬ (read_idx < shift) := by scalar_tac
  have h2 : ¬ (write_idx < read_idx) := by scalar_tac
  simp only [h1, h2, ↓reduceIte]
  step as ⟨ r', hr' ⟩
  step as ⟨ w', hw' ⟩
  refine ⟨{ read_idx := r', write_idx := w' }, rfl, ?_, ?_, ?_⟩
  · simp only []; omega
  · have hdiv : capacity.val ∣ shift.val := by
      refine ⟨threshold.val / capacity.val, ?_⟩
      have hdm := Nat.div_add_mod threshold.val capacity.val
      omega
    rcases hdiv with ⟨q, hq⟩
    have hr_eq : read_idx.val = r'.val + capacity.val * q := by omega
    rw [hr_eq, Nat.add_mul_mod_self_left]
  · have hdiv : capacity.val ∣ shift.val := by
      refine ⟨threshold.val / capacity.val, ?_⟩
      have hdm := Nat.div_add_mod threshold.val capacity.val
      omega
    rcases hdiv with ⟨q, hq⟩
    have hw_eq : write_idx.val = w'.val + capacity.val * q := by omega
    rw [hw_eq, Nat.add_mul_mod_self_left]

/- Informal: `RingBufferBounds.validate` guarantees `0 < initial_size ≤ max_size ≤ 1073741823`,
both bounds are powers of two, and `can_grow max_size max_size = false`
(`ResizableMultiReaderRingBuffer.scala:34-40,98-125`). -/
theorem ring_bounds_valid_implies_power_of_two_and_ordered
    (initial_size max_size : U32) :
    buffer.ring_buffer_bounds.RingBufferBounds.validate initial_size max_size ⦃ r =>
      match r with
      | none => True
      | some b =>
        0 < b.initial_size.val ∧
        b.initial_size.val ≤ b.max_size.val ∧
        b.max_size.val ≤ 1073741823 ∧
        buffer.ring_buffer_bounds.RingBufferBounds.is_power_of_two b.initial_size ⦃ p => p = true ⦄ ∧
        buffer.ring_buffer_bounds.RingBufferBounds.is_power_of_two b.max_size ⦃ p => p = true ⦄ ∧
        buffer.ring_buffer_bounds.RingBufferBounds.can_grow b.max_size b.max_size = ok false ⦄ := by
  unfold buffer.ring_buffer_bounds.RingBufferBounds.validate
  split
  · simp only [WP.spec_ok]
  · rename_i hne0
    split
    · simp only [WP.spec_ok]
    · rename_i hle_max
      split
      · simp only [WP.spec_ok]
      · rename_i hle_allowed
        have hpos_init : 0 < initial_size.val := by scalar_tac
        have hpos_max : 0 < max_size.val := by scalar_tac
        have hgt_init : initial_size > 0#u32 := by scalar_tac
        have hgt_max : max_size > 0#u32 := by scalar_tac
        unfold buffer.ring_buffer_bounds.RingBufferBounds.is_power_of_two
        simp only [hgt_init, ↓reduceIte]
        step as ⟨ s1, hs1 ⟩
        step as ⟨ m1, hm1 ⟩
        by_cases hp1 : m1 = 0#u32
        · simp only [hp1, decide_true, ↓reduceIte, hgt_max]
          step as ⟨ s2, hs2 ⟩
          step as ⟨ m2, hm2 ⟩
          by_cases hp2 : m2 = 0#u32
          · simp only [hp2, decide_true, ↓reduceIte, WP.spec_ok]
            refine ⟨hpos_init, by scalar_tac, ?_, ?_, ?_, ?_⟩
            · have hmax : buffer.ring_buffer_bounds.RingBufferBounds.MAX_ALLOWED_SIZE.val = 1073741823 := by
                simp [buffer.ring_buffer_bounds.RingBufferBounds.MAX_ALLOWED_SIZE]
              scalar_tac
            · simp only [hgt_init, ↓reduceIte]
              step as ⟨ s1', hs1' ⟩
              step as ⟨ m1', hm1' ⟩
              have hs_eq : s1' = s1 := by scalar_tac
              subst hs_eq
              have hm_eq : m1' = 0#u32 := by scalar_tac
              simp [hm_eq]
            · simp only [hgt_max, ↓reduceIte]
              step as ⟨ s2', hs2' ⟩
              step as ⟨ m2', hm2' ⟩
              have hs_eq : s2' = s2 := by scalar_tac
              subst hs_eq
              have hm_eq : m2' = 0#u32 := by scalar_tac
              simp [hm_eq]
            · unfold buffer.ring_buffer_bounds.RingBufferBounds.can_grow
              simp
          · simp only [hp2, decide_false, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        · simp only [hp1, decide_false, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]

-- ============================================================================
-- 11. Stage 4B supervision recovery and cancellation lifecycle
--     (`supervision_recovery.qnt`, `cancellation_lifecycle.qnt`, #1889)
-- ============================================================================

/- Informal: a negative `max_retries` never exhausts the budget (`Ops.scala:2375`). -/
theorem recover_budget_negative_unlimited (b : RecoverWithBudget) (hneg : b.max_retries.val < 0) :
    supervision.recover_with_budget.RecoverWithBudget.can_retry b = ok true := by
  unfold supervision.recover_with_budget.RecoverWithBudget.can_retry
  have hlt : b.max_retries < 0#i32 := by scalar_tac
  simp [hlt]

/- Informal: with `0 ≤ max_retries ≤ attempts`, `record_retry` rejects the switch, so `attempts`
never exceeds a non-negative `max_retries` (`recoverWithRespectsMaxRetries`). -/
theorem recover_budget_bounded_stops_at_max (b : RecoverWithBudget)
    (hnonneg : 0 ≤ b.max_retries.val) (hreached : b.max_retries.val ≤ b.attempts.val) :
    supervision.recover_with_budget.RecoverWithBudget.record_retry b =
      ok (core.result.Result.Err .Exhausted) := by
  unfold supervision.recover_with_budget.RecoverWithBudget.record_retry
    supervision.recover_with_budget.RecoverWithBudget.can_retry
  have hnot_neg : ¬ (b.max_retries < 0#i32) := by scalar_tac
  have hnot_lt : ¬ (b.attempts < b.max_retries) := by scalar_tac
  simp [hnot_neg, hnot_lt]

/- Informal: within a non-negative budget, `record_retry` accepts the switch, increments
`attempts` by one, and keeps `max_retries`. -/
theorem recover_budget_within_bound_increments (b : RecoverWithBudget)
    (hnonneg : 0 ≤ b.max_retries.val) (hbelow : b.attempts.val < b.max_retries.val) :
    supervision.recover_with_budget.RecoverWithBudget.record_retry b ⦃ r =>
      ∃ next, r = core.result.Result.Ok next ∧ next.attempts.val = b.attempts.val + 1 ∧
        next.max_retries = b.max_retries ⦄ := by
  unfold supervision.recover_with_budget.RecoverWithBudget.record_retry
    supervision.recover_with_budget.RecoverWithBudget.can_retry
  have hnot_neg : ¬ (b.max_retries < 0#i32) := by scalar_tac
  have hlt : b.attempts < b.max_retries := by scalar_tac
  have hm : (core.num.I32.MAX).val = I32.max := by
    simp [core.num.I32.MAX, I32.max_eq]; decide
  have hmax : b.attempts < core.num.I32.MAX := by scalar_tac
  simp only [hnot_neg, hlt, hmax, decide_true, ↓reduceIte, bind_ok]
  step as ⟨ inc, hinc ⟩
  exact ⟨_, rfl, by scalar_tac, rfl⟩

/- Informal: `DoOnCancel` reports a normal cancellation exactly for `NoMoreElementsNeeded`
and `StageWasCompleted` (`DoOnCancel.scala:48`). -/
theorem cancel_cause_normal_iff_not_failure (c : CancelCauseKind) :
    lifecycle.cancel_cause_kind.CancelCauseKind.is_normal_cancellation c = ok true ↔ c ≠ .Failure := by
  cases c <;> simp [lifecycle.cancel_cause_kind.CancelCauseKind.is_normal_cancellation]

/- Informal: once the stage terminated through another path, the `AfterDelay` timer never runs
the delayed strategy (`GraphStage.scala:779-784`). -/
theorem delayed_cancel_suppressed_after_terminal (d : DelayedCancellation) (hterm : d.terminated = true) :
    lifecycle.delayed_cancellation.DelayedCancellation.on_timer d = ok ({ pending := false, terminated := true }, false) := by
  cases d with | mk p t =>
  subst hterm
  cases p <;> simp [lifecycle.delayed_cancellation.DelayedCancellation.on_timer]

/- Informal: after one observed element, `doOnFirst` never fires again until `Restart` re-arms it
(`DoOnFirst.scala:51-75`). -/
theorem first_element_gate_fires_once (g : FirstElementGate) :
    ∃ g1 fired, lifecycle.first_element_gate.FirstElementGate.observe g = ok (g1, fired) ∧
      lifecycle.first_element_gate.FirstElementGate.observe g1 = ok (g1, false) :=
  ⟨{ armed := false }, g.armed, rfl, rfl⟩

/- Informal: with `Fail`, an element arriving at a full buffer (`current_len >= capacity`) fails the
stage instead of being enqueued (`Ops.scala:1007-1016`). -/
theorem buffer_fail_strategy_fails_when_full (current_len capacity : Std.U32)
    (hfull : capacity.val ≤ current_len.val) :
    buffering.buffer_overflow_policy.BufferOverflowPolicy.decide .Fail current_len capacity =
      ok .FailOverflow := by
  unfold buffering.buffer_overflow_policy.BufferOverflowPolicy.decide
  have hge : current_len >= capacity := by scalar_tac
  simp [hge]

/- Informal: with `Backpressure`, an element whose enqueue fills the buffer
(`current_len + 1 >= capacity`) is enqueued without pulling upstream (`Ops.scala:997-1005`).
Either the buffer is already full, or the remaining room `capacity - current_len` is at most one. -/
theorem buffer_backpressure_stops_pull_when_reaching_cap (current_len capacity : Std.U32)
    (hreach : capacity.val ≤ current_len.val + 1) :
    buffering.buffer_overflow_policy.BufferOverflowPolicy.decide .Backpressure current_len capacity ⦃ r =>
      r = .EnqueueAndBackpressure ⦄ := by
  unfold buffering.buffer_overflow_policy.BufferOverflowPolicy.decide
    buffering.buffer_overflow_policy.BufferOverflowPolicy.backpressure
  by_cases hlt : current_len < capacity
  · simp only [hlt, ↓reduceIte]
    step as ⟨ room, hroom ⟩
    have hsmall : ¬ (room > 1#u32) := by scalar_tac
    simp [hsmall]
  · simp [hlt]

/- Informal: the drop strategies always enqueue and pull, so they never fail the stage, whatever
the occupancy (`Ops.scala:961-996`). -/
theorem buffer_drop_strategies_never_fail (strategy : OverflowStrategyKind) (current_len capacity : Std.U32)
    (hdrop : strategy = .DropHead ∨ strategy = .DropTail ∨ strategy = .DropBuffer) :
    ∃ action, buffering.buffer_overflow_policy.BufferOverflowPolicy.decide strategy current_len capacity =
      ok action ∧ action ≠ .FailOverflow := by
  rcases hdrop with h | h | h <;> subst h <;>
    unfold buffering.buffer_overflow_policy.BufferOverflowPolicy.decide <;>
    by_cases hge : current_len >= capacity <;> simp [hge]

/- Informal: while an aggregate exists, an element whose cost exceeds the remaining budget is kept
as pending and the budget is left untouched; the stage then stops pulling (`Ops.scala:1146-1147`). -/
theorem batch_budget_defers_when_cost_exceeds_left (b : BatchBudget) (cost : Std.I64)
    (hagg : b.has_agg = true) (hover : b.left.val < cost.val) :
    buffering.batch_budget.BatchBudget.try_consume b cost =
      ok ({ b with has_pending := true }, .DeferToPending) := by
  unfold buffering.batch_budget.BatchBudget.try_consume
  have hlt : b.left < cost := by scalar_tac
  simp [hagg, hlt]

/- Informal: emitting the aggregate with no pending element resets the budget to `max` and leaves
no aggregate and no pending element behind (`Ops.scala:1081-1086,1102-1104`). -/
theorem batch_flush_restores_budget_after_emit (b : BatchBudget) :
    buffering.batch_budget.BatchBudget.flush_and_reseed b none =
      ok { max := b.max, left := b.max, has_agg := false, has_pending := false } := by
  simp [buffering.batch_budget.BatchBudget.flush_and_reseed, buffering.batch_budget.BatchBudget.new]

-- ============================================================================
-- 12. Stage 10 framing, ByteStringParser, FileIO and StreamConverters judgments
--     (`io_framing.qnt`, `io_file.qnt`, `io_stream_converters.qnt`, #1900)
-- ============================================================================

abbrev LengthFieldDecision := framing.length_field_decision.LengthFieldDecision
abbrev FrameLengthLimit := framing.frame_length_limit.FrameLengthLimit
abbrev OuterByteClass := framing.outer_byte_class.OuterByteClass
abbrev ParseRecursionBudget := byte_string_parser.parse_recursion_budget.ParseRecursionBudget
abbrev ChunkRead := file_io.chunk_read.ChunkRead
abbrev DispatcherSelection := file_io.dispatcher_selection.DispatcherSelection
abbrev SinkPullGate := converters.sink_pull_gate.SinkPullGate
abbrev ReadRequest := converters.read_request.ReadRequest
abbrev OutputStreamPermits := converters.output_stream_permits.OutputStreamPermits

/- Informal: the maximum-size check comes first in `lengthFieldDecision`, so a frame larger than
the maximum is rejected as too large whatever the decoded length (`Framing.scala:432-434`). -/
theorem length_field_too_large_precedes_negative (p f m x : I32) (c : Bool) (h : x.val < f.val) :
    framing.length_field_decision.LengthFieldDecision.decide p f m x c = ok .FrameTooLarge := by
  unfold framing.length_field_decision.LengthFieldDecision.decide
  have hgt : f > x := by scalar_tac
  simp [hgt]

/- Informal: with `computeFrameSize` (`custom` in Quint) the negative-length branch is skipped, so
the decision is never `NegativeLength` (`Framing.scala:435`, #27884). -/
theorem length_field_negative_ignored_when_computed (p f m x : I32) :
    framing.length_field_decision.LengthFieldDecision.decide p f m x true ≠ ok .NegativeLength := by
  unfold framing.length_field_decision.LengthFieldDecision.decide
  by_cases h1 : f > x
  · simp [h1]
  · by_cases h2 : f < m
    · simp [h1, h2]
    · simp [h1, h2]

/- Informal: a frame within the maximum, with no negative length to report, is rejected below the
minimum chunk size `lengthFieldOffset + lengthFieldLength` (`Framing.scala:437-439`). -/
theorem length_field_below_minimum_rejected (p f m x : I32) (c : Bool)
    (hmax : f.val ≤ x.val) (hlen : c = true ∨ 0 ≤ p.val) (hmin : f.val < m.val) :
    framing.length_field_decision.LengthFieldDecision.decide p f m x c = ok .BelowMinimumChunk := by
  unfold framing.length_field_decision.LengthFieldDecision.decide
  have h1 : ¬ (f > x) := by scalar_tac
  have h2 : f < m := by scalar_tac
  cases c with
  | true => simp [h1, h2]
  | false =>
    have hp : 0 ≤ p.val := by simpa using hlen
    have h3 : ¬ (p < 0#i32) := by scalar_tac
    simp [h1, h2, h3]

/- Informal: `lengthFieldDecision` accepts exactly when the frame is within the maximum, the
length is not negative (or was computed), and the frame covers the length field. -/
theorem length_field_accept_iff (p f m x : I32) (c : Bool) :
    framing.length_field_decision.LengthFieldDecision.decide p f m x c = ok .Accept ↔
      (f.val ≤ x.val ∧ (c = true ∨ 0 ≤ p.val) ∧ m.val ≤ f.val) := by
  unfold framing.length_field_decision.LengthFieldDecision.decide
  by_cases h1 : f > x
  · have : ¬ f.val ≤ x.val := by scalar_tac
    simp [h1, this]
  · have hx : f.val ≤ x.val := by scalar_tac
    by_cases h2 : f < m
    · have hm : ¬ m.val ≤ f.val := by scalar_tac
      cases c <;> by_cases h3 : p < 0#i32 <;> simp [h1, h2, h3, hm]
    · have hm : m.val ≤ f.val := by scalar_tac
      cases c with
      | true => simp [h1, h2, hx, hm]
      | false =>
        by_cases h3 : p < 0#i32
        · have hp : ¬ 0 ≤ p.val := by scalar_tac
          simp [h1, h3]
          intro _ hp'
          exact absurd hp' hp
        · have hp : 0 ≤ p.val := by scalar_tac
          simp [h1, h2, h3, hx, hp, hm]

/- Informal: `delimiterOverflow` is monotonic: once an unterminated run exceeds the maximum, any
longer run exceeds it too (`Framing.scala:271-281`). -/
theorem delimiter_overflow_monotonic (l : FrameLengthLimit) (a b : I32) (hab : a.val ≤ b.val)
    (ha : framing.frame_length_limit.FrameLengthLimit.is_exceeded_by l a = ok true) :
    framing.frame_length_limit.FrameLengthLimit.is_exceeded_by l b = ok true := by
  unfold framing.frame_length_limit.FrameLengthLimit.is_exceeded_by at *
  have hgt : a > l.maximum := by simpa using ha
  have hgt' : b > l.maximum := by scalar_tac
  simp [hgt']

/- Informal: `outerByteClass` partitions the outer bytes into exactly three classes: an object
start, a skipped byte, or an invalid byte (`JsonObjectParser.scala:171-181`). -/
theorem outer_byte_class_closed (c s : Bool) :
    (framing.outer_byte_class.OuterByteClass.of c s = ok .ObjectStart ↔ c = true) ∧
    (framing.outer_byte_class.OuterByteClass.of c s = ok .Skip ↔ (c = false ∧ s = true)) ∧
    (framing.outer_byte_class.OuterByteClass.of c s = ok .Invalid ↔ (c = false ∧ s = false)) := by
  cases c <;> cases s <;> simp [framing.outer_byte_class.OuterByteClass.of]

/-- `n` consecutive parse steps without output, as `ByteStringParser.doParse` takes them. -/
def parseStepsWithoutOutput : Nat → ParseRecursionBudget → Result (Option ParseRecursionBudget)
  | 0, b => ok (some b)
  | n + 1, b => do
    let r ← byte_string_parser.parse_recursion_budget.ParseRecursionBudget.try_step b
    match r with
    | none => ok none
    | some b' => parseStepsWithoutOutput n b'

/- Informal: a budget with `remaining < n` cannot take `n` steps; each successful step lowers
`remaining` by one, and the step at zero fails. -/
private theorem parse_steps_fail_when_over_budget (n : Nat) :
    ∀ (b : ParseRecursionBudget), b.remaining.val < n →
      parseStepsWithoutOutput n b ⦃ r => r = none ⦄ := by
  induction n with
  | zero => intro b h; exact absurd h (Nat.not_lt_zero _)
  | succ k ih =>
    intro b h
    simp only [parseStepsWithoutOutput]
    unfold byte_string_parser.parse_recursion_budget.ParseRecursionBudget.try_step
    split
    · simp [WP.spec_ok]
    · step as ⟨ i, hi ⟩
      have hlt : i.val < k := by scalar_tac
      exact ih { remaining := i } hlt

/- Informal: with `RECURSION_LIMIT` steps allowed, the loop that keeps producing no element fails
at the latest on step `RECURSION_LIMIT + 1` (`parseLoopBounded`, `ByteStringParser.scala:108-114`). -/
theorem parse_loop_fails_after_limit (limit : U32) :
    (do
      let b ← byte_string_parser.parse_recursion_budget.ParseRecursionBudget.new limit
      parseStepsWithoutOutput (limit.val + 1) b) ⦃ r => r = none ⦄ := by
  simp only [byte_string_parser.parse_recursion_budget.ParseRecursionBudget.new, bind_ok]
  exact parse_steps_fail_when_over_budget (limit.val + 1) { remaining := limit } (Nat.lt_succ_self _)

/- Informal: `isEndOfFile` holds for a read of zero or fewer bytes and for a read shorter than the
chunk (`IOSources.scala:117-128`). -/
theorem chunk_read_short_or_empty_is_eof (r : ChunkRead)
    (h : r.read_bytes.val ≤ 0 ∨ r.read_bytes.val < r.chunk_size.val) :
    file_io.chunk_read.ChunkRead.is_end_of_file r = ok true := by
  unfold file_io.chunk_read.ChunkRead.is_end_of_file
  by_cases h0 : r.read_bytes <= 0#i32
  · simp [h0]
  · have hlt : r.read_bytes < r.chunk_size := by scalar_tac
    simp [h0, hlt]

/- Informal: `selectDispatcher` picks the attribute's dispatcher whenever one is given, and the
blocking-io default otherwise. -/
theorem dispatcher_override_wins (o : Bool) :
    file_io.dispatcher_selection.DispatcherSelection.select o =
      ok (if o then .Attribute else .BlockingIo) := by
  cases o <;> rfl

/- Informal: `mayPull` keeps one slot for the terminal marker, so with at most one free slot the
stage does not pull (`InputStreamSinkStage.scala:78-80`). -/
theorem sink_pull_gate_needs_two_free_slots (g : SinkPullGate) (h : g.queue_remaining.val ≤ 1) :
    converters.sink_pull_gate.SinkPullGate.may_pull g = ok false := by
  unfold converters.sink_pull_gate.SinkPullGate.may_pull
  have hle : ¬ (g.queue_remaining > 1#i32) := by scalar_tac
  simp [hle]

/- Informal: `mayPull` never pulls while a pull is outstanding (`atMostOnePullOutstanding`). -/
theorem sink_pull_gate_no_double_pull (g : SinkPullGate) (h : g.already_pulled = true) :
    converters.sink_pull_gate.SinkPullGate.may_pull g = ok false := by
  unfold converters.sink_pull_gate.SinkPullGate.may_pull
  by_cases hq : g.queue_remaining > 1#i32 <;> simp [hq, h]

/- Informal: `readArgsValid` accepts exactly a non-empty array with `[begin, begin + length)` inside
it (`InputStreamSinkStage.scala:158-160`). -/
theorem read_request_valid_iff (r : ReadRequest) :
    converters.read_request.ReadRequest.is_valid r ⦃ v =>
      v = true ↔ (0 < r.array_length.val ∧ 0 ≤ r.begin.val ∧ 0 ≤ r.length.val ∧
        r.begin.val + r.length.val ≤ r.array_length.val) ⦄ := by
  unfold converters.read_request.ReadRequest.is_valid
  split
  · split
    · split
      · split
        · step as ⟨ i, hi ⟩
          constructor
          · intro hl
            refine ⟨?_, ?_, ?_, ?_⟩ <;> scalar_tac
          · rintro ⟨_, _, _, hle⟩
            scalar_tac
        · simp only [WP.spec_ok]
          constructor
          · intro hc; cases hc
          · rintro ⟨_, _, _, hle⟩
            exfalso
            scalar_tac
      · simp only [WP.spec_ok]
        constructor
        · intro hc; cases hc
        · rintro ⟨_, _, hl, _⟩
          exfalso
          scalar_tac
    · simp only [WP.spec_ok]
      constructor
      · intro hc; cases hc
      · rintro ⟨_, hb, _, _⟩
        exfalso
        scalar_tac
  · simp only [WP.spec_ok]
    constructor
    · intro hc; cases hc
    · rintro ⟨ha, _, _, _⟩
      exfalso
      scalar_tac

/- Informal: a new pool holds the whole buffer, zero and `usize::MAX` included, and its stage runs
(`new Semaphore(maxBuffer)`, `OutputStreamSourceStage.scala:53`). -/
theorem output_stream_permits_start_with_the_whole_buffer (n : Usize) :
    converters.output_stream_permits.OutputStreamPermits.new n ⦃ p =>
      p.available = n ∧ p.stopped = false ⦄ := by
  simp [converters.output_stream_permits.OutputStreamPermits.new]

/- Informal: once the stage has stopped, a writer is refused whatever number of permits is free,
so the stop comes before both other answers. -/
theorem output_stream_acquire_after_stop_is_detached (p : OutputStreamPermits)
    (h : p.stopped = true) :
    converters.output_stream_permits.OutputStreamPermits.acquire p = ok (p, .Detached) := by
  simp [converters.output_stream_permits.OutputStreamPermits.acquire, h]

/- Informal: with no free permit the writer of a running stage waits, and nothing is taken
(`tryAcquire`, `OutputStreamSourceStage.scala:85`). -/
theorem output_stream_acquire_without_permit_waits (p : OutputStreamPermits)
    (h : p.stopped = false) (h0 : p.available.val = 0) :
    converters.output_stream_permits.OutputStreamPermits.acquire p = ok (p, .Exhausted) := by
  have hz : p.available = 0#usize := by scalar_tac
  simp [converters.output_stream_permits.OutputStreamPermits.acquire, h, hz]

/- Informal: with a free permit the writer of a running stage gets exactly one
(`tryAcquire`, `OutputStreamSourceStage.scala:85`). -/
theorem output_stream_acquire_takes_one_permit (p : OutputStreamPermits)
    (h : p.stopped = false) (h0 : 0 < p.available.val) :
    converters.output_stream_permits.OutputStreamPermits.acquire p ⦃ r =>
      r.2 = .Acquired ∧ r.1.available.val + 1 = p.available.val ∧ r.1.stopped = false ⦄ := by
  unfold converters.output_stream_permits.OutputStreamPermits.acquire
  have hz : ¬ (p.available = 0#usize) := by scalar_tac
  simp only [h, hz, Bool.false_eq_true, ↓reduceIte]
  step as ⟨ i, hi ⟩
  scalar_tac

/- Informal: a pushed chunk gives exactly one permit back
(`semaphore.release()`, `OutputStreamSourceStage.scala:63`). -/
theorem output_stream_release_gives_one_permit (p : OutputStreamPermits)
    (h : p.stopped = false) (hm : p.available.val < Usize.max) :
    converters.output_stream_permits.OutputStreamPermits.release p ⦃ r =>
      r.available.val = p.available.val + 1 ∧ r.stopped = false ⦄ := by
  unfold converters.output_stream_permits.OutputStreamPermits.release
  have hne : ¬ (p.available = core.num.Usize.MAX) := by scalar_tac
  simp only [h, hne, Bool.false_eq_true, ↓reduceIte]
  step as ⟨ i, hi ⟩
  scalar_tac

/- Informal: a release at `usize::MAX` neither overflows nor changes the count. -/
theorem output_stream_release_at_the_maximum_keeps_the_count (p : OutputStreamPermits)
    (hm : p.available.val = Usize.max) :
    converters.output_stream_permits.OutputStreamPermits.release p = ok p := by
  have he : p.available = core.num.Usize.MAX := by scalar_tac
  simp [converters.output_stream_permits.OutputStreamPermits.release, he]

/- Informal: a release that comes after the stop changes nothing. -/
theorem output_stream_release_after_stop_changes_nothing (p : OutputStreamPermits)
    (h : p.stopped = true) :
    converters.output_stream_permits.OutputStreamPermits.release p = ok p := by
  simp [converters.output_stream_permits.OutputStreamPermits.release, h]

/- Informal: a stop keeps the count, and every later writer is refused, also after a release. -/
theorem output_stream_stop_keeps_the_count_and_is_final (p : OutputStreamPermits) :
    ∃ q, converters.output_stream_permits.OutputStreamPermits.stop p = ok q ∧
      q.available = p.available ∧ q.stopped = true ∧
      converters.output_stream_permits.OutputStreamPermits.release q = ok q ∧
      converters.output_stream_permits.OutputStreamPermits.acquire q = ok (q, .Detached) := by
  refine ⟨{ available := p.available, stopped := true }, rfl, rfl, rfl, ?_, ?_⟩
  · exact output_stream_release_after_stop_changes_nothing _ rfl
  · exact output_stream_acquire_after_stop_is_detached _ rfl

/- Informal: a permit that is taken and given back leaves the pool as it was, for every pool whose
writer got one: no permit is lost and none is made. -/
theorem output_stream_release_undoes_acquire (p q : OutputStreamPermits)
    (h : converters.output_stream_permits.OutputStreamPermits.acquire p = ok (q, .Acquired)) :
    converters.output_stream_permits.OutputStreamPermits.release q ⦃ r => r = p ⦄ := by
  rcases hs : p.stopped with _ | _
  · by_cases h0 : p.available.val = 0
    · rw [output_stream_acquire_without_permit_waits p hs h0] at h
      simp at h
    · have ha := output_stream_acquire_takes_one_permit p hs (by scalar_tac)
      rw [h] at ha
      simp only [WP.spec_ok] at ha
      obtain ⟨_, hav, hqs⟩ := ha
      refine WP.spec_mono (output_stream_release_gives_one_permit q hqs (by scalar_tac)) ?_
      rintro r ⟨hrv, hrs⟩
      have : r.available = p.available := by scalar_tac
      cases r; cases p; simp_all
  · rw [output_stream_acquire_after_stop_is_detached p hs] at h
    simp at h

-- ============================================================================
-- Compression (`io_compression.qnt`, #1900 stage 10B-2)
-- ============================================================================

abbrev Crc32 := compression.crc32.Crc32

/- Informal: a right shift of a `u32` by the literal 1 is in range, so it never fails. -/
private theorem u32_shift_one_ok (r : U32) : ∃ z, r >>> 1#i32 = ok z := by
  simp only [HShiftRight.hShiftRight, UScalar.shiftRight_IScalar, UScalar.shiftRight]
  simp

/- Informal: `bit_step` is a mask test, a shift and possibly an xor; none of them fails. -/
private theorem crc32_bit_step_ok (r : U32) : ∃ v, compression.crc32.Crc32.bit_step r = ok v := by
  unfold compression.crc32.Crc32.bit_step
  obtain ⟨z, hz⟩ := u32_shift_one_ok r
  simp only [lift, bind_ok]
  split <;> simp [hz]

/- Informal: the bit loop runs from `bit` up to 8; each round is one total `bit_step` and an
increment that stays below `i32::MAX`. Induction on the rounds left. -/
private theorem crc32_byte_step_loop_ok :
    ∀ (k : Nat) (v : U32) (bit : I32), 0 ≤ bit.val → bit.val + k = 8 →
      ∃ w, compression.crc32.Crc32.byte_step_loop v bit = ok w := by
  intro k
  induction k with
  | zero =>
    intro v bit _ hk
    unfold compression.crc32.Crc32.byte_step_loop
    have hge : ¬ (bit < 8#i32) := by scalar_tac
    simp [hge]
  | succ k ih =>
    intro v bit h0 hk
    unfold compression.crc32.Crc32.byte_step_loop
    have hlt : bit < 8#i32 := by scalar_tac
    obtain ⟨v1, hv1⟩ := crc32_bit_step_ok v
    have hadd : ∃ b1, bit + 1#i32 = ok b1 ∧ b1.val = bit.val + 1 := by
      have h := @IScalar.add_equiv .I32 bit (1#i32)
      split at h
      next z heq =>
        obtain ⟨_, hval, _⟩ := h
        simp at heq
        exact ⟨z, heq, by scalar_tac⟩
      next heq =>
        exfalso
        apply h
        simp [IScalar.inBounds]
        scalar_tac
      next => exact h.elim
    obtain ⟨b1, hb1, hb1v⟩ := hadd
    simp only [hlt, ↓reduceIte, hv1, hb1, bind_ok]
    exact ih v1 b1 (by scalar_tac) (by scalar_tac)

/- Informal: a byte step is an xor with the byte and the eight-round bit loop. -/
private theorem crc32_byte_step_ok (r : U32) (b : U8) :
    ∃ w, compression.crc32.Crc32.byte_step r b = ok w := by
  unfold compression.crc32.Crc32.byte_step
  simp only [lift, bind_ok]
  exact crc32_byte_step_loop_ok 8 _ 0#i32 (by simp) (by simp)

/- Informal: from index `i` the update loop feeds exactly the bytes `drop i` through `byte_step`,
in order; each round advances the index by one below the slice length. Induction on the bytes
left. -/
private theorem crc32_update_loop_fold (bytes : Slice U8) :
    ∀ (k : Nat) (r : U32) (i : Usize), i.val + k = bytes.val.length →
      compression.crc32.Crc32.update_loop bytes r i =
        (bytes.val.drop i.val).foldlM compression.crc32.Crc32.byte_step r := by
  intro k
  induction k with
  | zero =>
    intro r i hi
    unfold compression.crc32.Crc32.update_loop
    have hnotlt : ¬ (i < Slice.len bytes) := by scalar_tac
    have hdrop : bytes.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp only [hnotlt, ↓reduceIte, hdrop, List.foldlM_nil]
    rfl
  | succ k ih =>
    intro r i hi
    unfold compression.crc32.Crc32.update_loop
    have hlt : i < Slice.len bytes := by scalar_tac
    have hlt_nat : i.val < bytes.val.length := by scalar_tac
    have hidx : Slice.index_usize bytes i = ok (bytes.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    obtain ⟨r1, hr1⟩ := crc32_byte_step_ok r (bytes.val[i.val]'hlt_nat)
    have hadd : ∃ i1, i + 1#usize = ok i1 ∧ i1.val = i.val + 1 := by
      have h := @UScalar.add_equiv .Usize i (1#usize)
      split at h
      next z heq =>
        obtain ⟨_, hval, _⟩ := h
        simp at heq
        exact ⟨z, heq, by scalar_tac⟩
      next heq =>
        exfalso
        apply h
        simp [UScalar.inBounds]
        scalar_tac
      next => exact h.elim
    obtain ⟨i1, hi1, hi1v⟩ := hadd
    have hdrop : bytes.val.drop i.val = bytes.val[i.val]'hlt_nat :: bytes.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hlt_nat
    have hrest := ih r1 i1 (by scalar_tac)
    rw [hi1v] at hrest
    simp only [hlt, ↓reduceIte, hidx, hr1, hi1, bind_tc_ok, bind_ok, hdrop, List.foldlM_cons, hrest]

/- Informal: `update` runs the loop from index 0, so it folds `byte_step` over the whole slice. -/
private theorem crc32_update_fold (c : Crc32) (bytes : Slice U8) :
    compression.crc32.Crc32.update c bytes =
      (do let r ← bytes.val.foldlM compression.crc32.Crc32.byte_step c.register; ok { register := r }) := by
  unfold compression.crc32.Crc32.update
  rw [crc32_update_loop_fold bytes bytes.val.length c.register 0#usize (by simp)]
  simp

/- Informal: every byte step returns a register, so folding them over any list does too. -/
private theorem crc32_fold_ok :
    ∀ (l : List U8) (r : U32), ∃ v, l.foldlM compression.crc32.Crc32.byte_step r = ok v
  | [], r => ⟨r, rfl⟩
  | x :: xs, r => by
    obtain ⟨r1, h1⟩ := crc32_byte_step_ok r x
    obtain ⟨v, hv⟩ := crc32_fold_ok xs r1
    exact ⟨v, by simp [List.foldlM_cons, h1, hv]⟩

/- Informal: both sides fold `byte_step` over `a ++ b` (`List.foldlM_append`): the gzip decoder
updates the checksum chunk by chunk and gets the checksum of the whole member (`crc32Update`,
`GzipDecompressor.scala:39-40`). -/
theorem crc32_update_append (c : Crc32) (a b ab : Slice U8) (h : ab.val = a.val ++ b.val) :
    (do let x ← compression.crc32.Crc32.update c a; compression.crc32.Crc32.update x b) =
      compression.crc32.Crc32.update c ab := by
  obtain ⟨va, hva⟩ := crc32_fold_ok a.val c.register
  obtain ⟨vb, hvb⟩ := crc32_fold_ok b.val va
  simp [crc32_update_fold, h, List.foldlM_append, hva, hvb]

/- Informal: a wrong magic byte decides `NotGzip` before the method is looked at
(`GzipDecompressor.scala:47`). -/
theorem gzip_header_magic_checked_first (id1 id2 m : U8) (h : id1 ≠ 31#u8 ∨ id2 ≠ 139#u8) :
    compression.gzip_header_decision.GzipHeaderDecision.decide id1 id2 m = ok .NotGzip := by
  unfold compression.gzip_header_decision.GzipHeaderDecision.decide
  rcases h with h | h
  · simp [compression.gzip_header_decision.GzipHeaderDecision.first_magic_matches,
      compression.gzip_header_decision.ID1, h]
  · by_cases h1 : id1 = 31#u8 <;>
      simp [compression.gzip_header_decision.GzipHeaderDecision.first_magic_matches,
        compression.gzip_header_decision.GzipHeaderDecision.second_magic_matches,
        compression.gzip_header_decision.ID1, compression.gzip_header_decision.ID2, h, h1]

theorem gzip_first_magic_matches_iff (byte : U8) :
    compression.gzip_header_decision.GzipHeaderDecision.first_magic_matches byte = ok true ↔ byte = 31#u8 := by
  simp [compression.gzip_header_decision.GzipHeaderDecision.first_magic_matches, compression.gzip_header_decision.ID1]

theorem gzip_second_magic_matches_iff (byte : U8) :
    compression.gzip_header_decision.GzipHeaderDecision.second_magic_matches byte = ok true ↔ byte = 139#u8 := by
  simp [compression.gzip_header_decision.GzipHeaderDecision.second_magic_matches, compression.gzip_header_decision.ID2]

/- Informal: the header is accepted exactly for the magic `1f 8b` and method 8 (deflate). -/
theorem gzip_header_accept_iff (id1 id2 m : U8) :
    compression.gzip_header_decision.GzipHeaderDecision.decide id1 id2 m = ok .Accept ↔
      (id1 = 31#u8 ∧ id2 = 139#u8 ∧ m = 8#u8) := by
  unfold compression.gzip_header_decision.GzipHeaderDecision.decide
  by_cases h1 : id1 = 31#u8 <;> by_cases h2 : id2 = 139#u8 <;> by_cases h3 : m = 8#u8 <;>
    simp [compression.gzip_header_decision.GzipHeaderDecision.first_magic_matches,
      compression.gzip_header_decision.GzipHeaderDecision.second_magic_matches,
      compression.gzip_header_decision.ID1, compression.gzip_header_decision.ID2,
      compression.gzip_header_decision.DEFLATE_METHOD, h1, h2, h3]

/- Informal: a FLG bit is set exactly when masking the byte with it leaves something. -/
theorem gzip_flag_set_iff (f : compression.gzip_flags.GzipFlags) (bit : U8) :
    compression.gzip_flags.GzipFlags.is_set f bit = ok (f.flags &&& bit != 0#u8) := by
  unfold compression.gzip_flags.GzipFlags.is_set
  simp [lift]

theorem gzip_checksum_matches_iff (read_crc crc : U32) :
    compression.gzip_trailer_decision.GzipTrailerDecision.checksum_matches read_crc crc = ok true ↔ read_crc = crc := by
  simp [compression.gzip_trailer_decision.GzipTrailerDecision.checksum_matches]

/- Informal: the trailer is accepted exactly when the CRC-32 matches and the size equals the
inflated byte count modulo 2^32 (`GzipDecompressor.scala:68-70`, RFC 1952 ISIZE). -/
theorem gzip_trailer_accept_iff (rc c rs : U32) (bw : U64) :
    compression.gzip_trailer_decision.GzipTrailerDecision.decide rc c rs bw = ok .Accept ↔
      (rc = c ∧ rs.val = bw.val % 2 ^ 32) := by
  unfold compression.gzip_trailer_decision.GzipTrailerDecision.decide
  by_cases hc : rc = c
  · by_cases hs : rs = UScalar.cast .U32 bw
    · simp [compression.gzip_trailer_decision.GzipTrailerDecision.checksum_matches, lift, hc, hs]
    · simp [compression.gzip_trailer_decision.GzipTrailerDecision.checksum_matches, lift, hc]
  · simp [compression.gzip_trailer_decision.GzipTrailerDecision.checksum_matches, hc]

/- Informal: `requireSlice` accepts exactly non-negative offset and length with
`offset + length ≤ size` (`ZstdDictionaryImpl.scala:32-36`). -/
theorem dictionary_slice_within_iff (o l sz : I32) :
    compression.dictionary_slice.DictionarySlice.is_within o l sz ⦃ v =>
      v = true ↔ (0 ≤ o.val ∧ 0 ≤ l.val ∧ 0 ≤ sz.val ∧ o.val + l.val ≤ sz.val) ⦄ := by
  unfold compression.dictionary_slice.DictionarySlice.is_within
  split
  · split
    · split
      · step*
      · simp only [WP.spec_ok]
        constructor
        · intro hc; cases hc
        · rintro ⟨_, _, _, _⟩
          exfalso
          scalar_tac
    · simp only [WP.spec_ok]
      constructor
      · intro hc; cases hc
      · rintro ⟨_, _, _, _⟩
        exfalso
        scalar_tac
  · simp only [WP.spec_ok]
    constructor
    · intro hc; cases hc
    · rintro ⟨_, _, _, _⟩
      exfalso
      scalar_tac

/- Informal: a dictionary is rejected exactly when only one of offset and length is given
(`ZstdCompressor.scala:89-90`). -/
theorem dictionary_shape_unpaired_iff (hl ho hn : Bool) :
    compression.dictionary_shape.DictionaryShape.classify hl ho hn = ok .Unpaired ↔ ho ≠ hn := by
  unfold compression.dictionary_shape.DictionaryShape.classify
  cases hl <;> cases ho <;> cases hn <;> simp

/- Informal: `windowLog` 0 means the default of the level and is always valid. -/
theorem zstd_window_log_zero_valid :
    compression.zstd_parameter_bounds.ZstdParameterBounds.window_log_valid 0#i32 = ok true := by
  unfold compression.zstd_parameter_bounds.ZstdParameterBounds.window_log_valid
  simp

/- Informal: decompression settings need a positive chunk limit whatever the window limit is
(`ZstdDecompressionSettings.scala:36`). -/
theorem zstd_decompression_needs_positive_chunk (m w : I32) (h : m.val ≤ 0) :
    compression.zstd_parameter_bounds.ZstdParameterBounds.decompression_valid m w = ok false := by
  unfold compression.zstd_parameter_bounds.ZstdParameterBounds.decompression_valid
  have hle : ¬ (m > 0#i32) := by scalar_tac
  simp [hle]

/- Informal: on upstream finish the zstd decoder completes exactly when no input and no held output
remain and the last frame is complete (`ZstdDecompressor.scala:112-137`). -/
theorem zstd_finish_completes_iff (hi op fc oa : Bool) :
    compression.zstd_finish_decision.ZstdFinishDecision.on_upstream_finish hi op fc oa = ok .Complete ↔
      (hi = false ∧ op = false ∧ fc = true) := by
  unfold compression.zstd_finish_decision.ZstdFinishDecision.on_upstream_finish
  unfold compression.zstd_finish_decision.ZstdFinishDecision.finish
  cases hi <;> cases op <;> cases fc <;> cases oa <;> simp

/- Informal: it fails with `Truncated zstd stream` exactly when nothing is left but a frame is open. -/
theorem zstd_finish_truncated_iff (hi op fc oa : Bool) :
    compression.zstd_finish_decision.ZstdFinishDecision.on_upstream_finish hi op fc oa = ok .Truncated ↔
      (hi = false ∧ op = false ∧ fc = false) := by
  unfold compression.zstd_finish_decision.ZstdFinishDecision.on_upstream_finish
  unfold compression.zstd_finish_decision.ZstdFinishDecision.finish
  cases hi <;> cases op <;> cases fc <;> cases oa <;> simp

/- Informal: zstd may hold output exactly when the frame is open and the buffer was filled
(`ZstdDecompressor.scala:125-126`). -/
theorem zstd_output_pending_iff (fc full : Bool) :
    compression.zstd_finish_decision.ZstdFinishDecision.output_pending fc full = ok (!fc && full) := by
  unfold compression.zstd_finish_decision.ZstdFinishDecision.output_pending
  cases fc <;> cases full <;> simp

/- Informal: a non-empty compressed element is pushed and an empty one pulls upstream
(`CompressionUtils.scala:46-47`). -/
theorem compressed_output_push_iff (n : Usize) :
    compression.compressed_output.CompressedOutput.of n = ok .Push ↔ 0 < n.val := by
  unfold compression.compressed_output.CompressedOutput.of
  by_cases h : n > 0#usize
  · have hv : 0 < n.val := by scalar_tac
    simp [h, hv]
  · have hv : ¬ 0 < n.val := by scalar_tac
    simp [h, hv]

/- Informal: accepted plaintext drains exactly when the plaintext output has cancelled, the closing mode
does not ignore that, the session is established and plaintext waits (`TlsGraphStage.scala:429-434`). -/
theorem tls_drains_accepted_iff (s : tls.tls_drain_state.TlsDrainState) :
    tls.tls_drain_state.TlsDrainState.drains_accepted s = ok true ↔
      (s.output_cancelled = true ∧ s.cancel_ignored = false ∧ s.session_established = true ∧
        s.plaintext_waits = true) := by
  obtain ⟨c, i, e, w⟩ := s
  unfold tls.tls_drain_state.TlsDrainState.drains_accepted
  cases c <;> cases i <;> cases e <;> cases w <;> simp

/- Informal: a flush completes without a wrap exactly when the engine has closed its outbound side or the
transport output is closed (`TlsGraphStage.scala:315-316`). -/
theorem tls_flush_completes_iff (od oc nw dm : Bool) :
    tls.tls_flush_step.TlsFlushStep.next od oc nw dm = ok .Complete ↔ (od = true ∨ oc = true) := by
  unfold tls.tls_flush_step.TlsFlushStep.next
  cases od <;> cases oc <;> cases nw <;> cases dm <;> simp

/- Informal: a flush wraps exactly when it is not complete, the engine needs a wrap and the transport output
has demand (`TlsGraphStage.scala:205`, `312-313`). -/
theorem tls_flush_wraps_iff (od oc nw dm : Bool) :
    tls.tls_flush_step.TlsFlushStep.next od oc nw dm = ok .Wrap ↔
      (od = false ∧ oc = false ∧ nw = true ∧ dm = true) := by
  unfold tls.tls_flush_step.TlsFlushStep.next
  cases od <;> cases oc <;> cases nw <;> cases dm <;> simp

/- Informal: a flush waits exactly when it is not complete and the wrap or the demand is missing
(`TlsGraphStage.scala:205`, `223`). -/
theorem tls_flush_waits_iff (od oc nw dm : Bool) :
    tls.tls_flush_step.TlsFlushStep.next od oc nw dm = ok .Wait ↔
      (od = false ∧ oc = false ∧ (nw = false ∨ dm = false)) := by
  unfold tls.tls_flush_step.TlsFlushStep.next
  cases od <;> cases oc <;> cases nw <;> cases dm <;> simp

/- Informal: a wrap completes the stage exactly when its status is `CLOSED` and the inbound side is done
(`TlsGraphStage.scala:463-465`). -/
theorem tls_flush_wrap_completes_iff (cl ib pr nw : Bool) :
    tls.tls_flush_wrap.TlsFlushWrap.judge cl ib pr nw = ok .Complete ↔ (cl = true ∧ ib = true) := by
  unfold tls.tls_flush_wrap.TlsFlushWrap.judge
  cases cl <;> cases ib <;> cases pr <;> cases nw <;> simp

/- Informal: the wait for the peer starts exactly when the status is `CLOSED` and the inbound side is open
(`TlsGraphStage.scala:463-466`). -/
theorem tls_flush_wrap_awaits_close_iff (cl ib pr nw : Bool) :
    tls.tls_flush_wrap.TlsFlushWrap.judge cl ib pr nw = ok .AwaitClose ↔ (cl = true ∧ ib = false) := by
  unfold tls.tls_flush_wrap.TlsFlushWrap.judge
  cases cl <;> cases ib <;> cases pr <;> cases nw <;> simp

/- Informal: the flush goes on exactly when the status is not `CLOSED` and the wrap gave bytes or needs no
successor, whatever the inbound side is (`TlsGraphStage.scala:457-461`). -/
theorem tls_flush_wrap_goes_on_iff (cl ib pr nw : Bool) :
    tls.tls_flush_wrap.TlsFlushWrap.judge cl ib pr nw = ok .Continue ↔
      (cl = false ∧ (pr = true ∨ nw = false)) := by
  unfold tls.tls_flush_wrap.TlsFlushWrap.judge
  cases cl <;> cases ib <;> cases pr <;> cases nw <;> simp

/- Informal: the flush is stuck exactly when a wrap without output asks for another one
(`TlsGraphStage.scala:458-459`). -/
theorem tls_flush_wrap_stuck_iff (cl ib pr nw : Bool) :
    tls.tls_flush_wrap.TlsFlushWrap.judge cl ib pr nw = ok .Stuck ↔
      (cl = false ∧ pr = false ∧ nw = true) := by
  unfold tls.tls_flush_wrap.TlsFlushWrap.judge
  cases cl <;> cases ib <;> cases pr <;> cases nw <;> simp

/- Informal: the next turn flushes exactly in the flush itself or behind a completed plaintext input whose
`close_notify` the engine still owes (`TlsGraphStage.scala:246-248`, `256-261`). -/
theorem tls_owes_flush_iff (p : tls.tls_phase.TlsPhase) (owed : Bool) :
    tls.tls_phase.TlsPhase.owes_flush p owed = ok true ↔
      (p = .FlushingOutbound ∨ (p = .OutboundClosed ∧ owed = true)) := by
  unfold tls.tls_phase.TlsPhase.owes_flush
  cases p <;> cases owed <;> simp

/- Informal: records are read without demand only while the stage waits for the peer. Otherwise the plaintext
has to be taken, no flush may run, and a `close_notify` that the engine owes needs demand of the transport
(`TlsGraphStage.scala:301-307`, `330-331`). -/
theorem tls_reads_records_iff (p : tls.tls_phase.TlsPhase) (owed dm tk : Bool) :
    tls.tls_phase.TlsPhase.reads_records p owed dm tk = ok true ↔
      (p = .AwaitingClose ∨
        (p ≠ .FlushingOutbound ∧ tk = true ∧ (p = .OutboundClosed → owed = true → dm = true))) := by
  unfold tls.tls_phase.TlsPhase.reads_records
  cases p <;> cases owed <;> cases dm <;> cases tk <;> simp

/- Informal: only more bytes help exactly when nothing is held or the held record is incomplete
(`TlsGraphStage.scala:336-339`, `1060`). -/
theorem tls_transport_input_needs_bytes_iff (i : tls.tls_transport_input.TlsTransportInput) :
    tls.tls_transport_input.TlsTransportInput.needs_bytes i = ok true ↔
      (i.holds_bytes = false ∨ i.incomplete = true) := by
  obtain ⟨e, h, c⟩ := i
  unfold tls.tls_transport_input.TlsTransportInput.needs_bytes
  cases h <;> cases c <;> simp

/- Informal: the transport input is depleted exactly when it has ended and holds no complete record
(`TlsGraphStage.scala:1063-1066`). -/
theorem tls_transport_input_depleted_iff (i : tls.tls_transport_input.TlsTransportInput) :
    tls.tls_transport_input.TlsTransportInput.is_depleted i = ok true ↔
      (i.ended = true ∧ (i.holds_bytes = false ∨ i.incomplete = true)) := by
  obtain ⟨e, h, c⟩ := i
  unfold tls.tls_transport_input.TlsTransportInput.is_depleted
    tls.tls_transport_input.TlsTransportInput.needs_bytes
  cases e <;> cases h <;> cases c <;> simp

/- Informal: the engine gets the held bytes exactly when they reach the end of the record, or when no more bytes
would help: another protocol, an unknown content type, or a fragment above 2^14 + 2048 bytes
(`TlsEngineHelpers.scala:69-84`). -/
theorem tls_record_complete_iff (h : tls.record_header.RecordHeader) (held : Std.Usize) :
    tls.record_header.RecordHeader.is_complete_in h held = ok true ↔
      (h.major_version.val ≠ 3 ∨ h.content_type.val < 20 ∨ 23 < h.content_type.val ∨
        18432 < h.fragment_length.val ∨ h.fragment_length.val + 5 ≤ held.val) := by
  obtain ⟨c, m, n⟩ := h
  unfold tls.record_header.RecordHeader.is_complete_in
  simp only [global_simps]
  split
  · simp; scalar_tac
  · split
    · simp; scalar_tac
    · split
      · simp; scalar_tac
      · split
        · simp; scalar_tac
        · have hadd := Std.Usize.add_spec (x := 5#usize) (y := n) (by scalar_tac)
          cases hs : (5#usize + n : Result Std.Usize) with
          | ret s =>
            rw [hs] at hadd
            have hv := (WP.spec_ok s).mp hadd
            simp; scalar_tac
          | vis e k => rw [hs] at hadd; exact ((WP.spec_vis e k).mp hadd).elim
          | div => rw [hs] at hadd; exact (WP.spec_div.mp hadd).elim

/-- The bytes start with a record that the engine can work on: all five bytes of the header are there, and either
the header is one that the engine refuses or the whole fragment follows it (`TlsEngineHelpers.scala:69-84`). -/
def StartsWithRecord : List Std.U8 → Prop
  | content :: major :: _ :: high :: low :: fragment =>
    major.val ≠ 3 ∨ content.val < 20 ∨ 23 < content.val ∨
      18432 < high.val * 256 + low.val ∨ high.val * 256 + low.val ≤ fragment.length
  | _ => False

private theorem ok_of_spec {α : Type} {r : Result α} {p : α → Prop} (h : r ⦃ v => p v ⦄) :
    ∃ v, r = ok v ∧ p v := by
  cases r with
  | ret v => exact ⟨v, rfl, (WP.spec_ok v).mp h⟩
  | vis e k => exact ((WP.spec_vis e k).mp h).elim
  | div => exact (WP.spec_div.mp h).elim

private theorem record_complete_total (h : tls.record_header.RecordHeader) (held : Std.Usize) :
    ∃ b, tls.record_header.RecordHeader.is_complete_in h held = ok b := by
  obtain ⟨c, m, n⟩ := h
  unfold tls.record_header.RecordHeader.is_complete_in
  simp only [global_simps]
  split
  · exact ⟨_, rfl⟩
  · split
    · exact ⟨_, rfl⟩
    · split
      · exact ⟨_, rfl⟩
      · split
        · exact ⟨_, rfl⟩
        · obtain ⟨size, hsize, _⟩ :=
            ok_of_spec (Std.Usize.add_spec (x := 5#usize) (y := n) (by scalar_tac))
          exact ⟨decide (held ≥ size), by simp [hsize]⟩

private theorem record_at_start_spec (held : Slice Std.U8) :
    ∃ b, tls.record_header.RecordHeader.is_complete_at_start_of held = ok b ∧
      (b = true ↔ StartsWithRecord held.val) := by
  unfold tls.record_header.RecordHeader.is_complete_at_start_of
  simp only [global_simps]
  match bytes : held.val with
  | [] =>
    have hsize : held.val.length < 5 := by simp [bytes]
    have hlen : Slice.len held < 5#usize := by scalar_tac
    exact ⟨false, by rw [ite_eq_left hlen], by simp [StartsWithRecord]⟩
  | [_] =>
    have hsize : held.val.length < 5 := by simp [bytes]
    have hlen : Slice.len held < 5#usize := by scalar_tac
    exact ⟨false, by rw [ite_eq_left hlen], by simp [StartsWithRecord]⟩
  | [_, _] =>
    have hsize : held.val.length < 5 := by simp [bytes]
    have hlen : Slice.len held < 5#usize := by scalar_tac
    exact ⟨false, by rw [ite_eq_left hlen], by simp [StartsWithRecord]⟩
  | [_, _, _] =>
    have hsize : held.val.length < 5 := by simp [bytes]
    have hlen : Slice.len held < 5#usize := by scalar_tac
    exact ⟨false, by rw [ite_eq_left hlen], by simp [StartsWithRecord]⟩
  | [_, _, _, _] =>
    have hsize : held.val.length < 5 := by simp [bytes]
    have hlen : Slice.len held < 5#usize := by scalar_tac
    exact ⟨false, by rw [ite_eq_left hlen], by simp [StartsWithRecord]⟩
  | content :: major :: version :: high :: low :: fragment =>
    have hsize : held.val.length = fragment.length + 5 := by simp [bytes]
    have hheld : (Slice.len held).val = fragment.length + 5 := by scalar_tac
    have hlen : ¬ (Slice.len held < 5#usize) := by scalar_tac
    have h0 : Slice.index_usize held 0#usize = ok content := by simp [Slice.index_usize, bytes]
    have h1 : Slice.index_usize held 1#usize = ok major := by simp [Slice.index_usize, bytes]
    have h3 : Slice.index_usize held 3#usize = ok high := by simp [Slice.index_usize, bytes]
    have h4 : Slice.index_usize held 4#usize = ok low := by simp [Slice.index_usize, bytes]
    have hhigh : (UScalar.cast .Usize high : Std.Usize).val = high.val := by
      have hcast := UScalar.cast_inBounds_spec .Usize high (by scalar_tac)
      simpa only [lift, WP.spec_ok] using hcast
    have hlow : (UScalar.cast .Usize low : Std.Usize).val = low.val := by
      have hcast := UScalar.cast_inBounds_spec .Usize low (by scalar_tac)
      simpa only [lift, WP.spec_ok] using hcast
    obtain ⟨shifted, hshift, vshift⟩ := ok_of_spec
      (Std.Usize.mul_spec (x := UScalar.cast .Usize high) (y := 256#usize) (by scalar_tac))
    obtain ⟨size, hsum, vsum⟩ := ok_of_spec
      (Std.Usize.add_spec (x := shifted) (y := UScalar.cast .Usize low) (by scalar_tac))
    obtain ⟨b, hb⟩ :=
      record_complete_total ⟨content, major, size⟩ (Slice.len held)
    have hiff := tls_record_complete_iff ⟨content, major, size⟩ (Slice.len held)
    refine ⟨b, ?_, ?_⟩
    · rw [ite_eq_right hlen]
      simp only [h0, h1, h3, h4, hshift, hsum, hb, lift, bind_ok]
    · rw [hb] at hiff
      have hval : size.val = high.val * 256 + low.val := by scalar_tac
      simp only [ok.injEq] at hiff
      rw [hiff]
      simp only [StartsWithRecord, hheld, hval, Nat.add_le_add_iff_right]

/- Informal: the held bytes count as a record exactly when they start with one that the engine can work on, for
every byte string (`TlsEngineHelpers.scala:69-84`). -/
theorem tls_record_at_start_iff (held : Slice Std.U8) :
    tls.record_header.RecordHeader.is_complete_at_start_of held = ok true ↔ StartsWithRecord held.val := by
  obtain ⟨b, hb, hiff⟩ := record_at_start_spec held
  rw [hb, ← hiff]
  simp

/- Informal: only the start of a record is left exactly after `BUFFER_UNDERFLOW`, or after an `OK` that lets
Pekko unwrap the rest at once when no record is in that rest. Bytes put back behind `NEED_WRAP` or `FINISHED`,
and bytes behind `CLOSED` or `BUFFER_OVERFLOW`, are never taken for a partial record
(`TlsGraphStage.scala:512-552`). -/
theorem tls_unwrap_leaves_incomplete_iff (st : tls.unwrap.tls_unwrap_status.TlsUnwrapStatus)
    (hs : tls.unwrap.tls_unwrap_handshake.TlsUnwrapHandshake) (unread : Slice Std.U8) :
    tls.unwrap.tls_unwrap_status.TlsUnwrapStatus.leaves_incomplete_record st hs unread = ok true ↔
      (st = .BufferUnderflow ∨
        (st = .Ok ∧ hs ≠ .NeedWrap ∧ hs ≠ .Finished ∧ ¬ StartsWithRecord unread.val)) := by
  obtain ⟨b, hb, hiff⟩ := record_at_start_spec unread
  unfold tls.unwrap.tls_unwrap_status.TlsUnwrapStatus.leaves_incomplete_record
  rw [← hiff]
  cases st <;> cases hs <;> cases b <;> simp [hb]

/- Informal: the classification never fails, whatever the engine answers and whatever bytes are left, so the end
of the transport input is always judged (`TlsGraphStage.scala:1063-1066`). -/
theorem tls_unwrap_classifies (st : tls.unwrap.tls_unwrap_status.TlsUnwrapStatus)
    (hs : tls.unwrap.tls_unwrap_handshake.TlsUnwrapHandshake) (unread : Slice Std.U8) :
    ∃ b, tls.unwrap.tls_unwrap_status.TlsUnwrapStatus.leaves_incomplete_record st hs unread = ok b := by
  obtain ⟨b, hb, _⟩ := record_at_start_spec unread
  unfold tls.unwrap.tls_unwrap_status.TlsUnwrapStatus.leaves_incomplete_record
  cases st <;> cases hs <;> simp [hb]

/- Informal: a depleted transport input closes the inbound side exactly in the three phases that still read for
the user, and a drain of accepted plaintext goes first (`TlsGraphStage.scala:350-358`, `426-427`). -/
theorem tls_ends_inbound_iff (p : tls.tls_phase.TlsPhase)
    (i : tls.tls_transport_input.TlsTransportInput) (dr : Bool) :
    tls.tls_phase.TlsPhase.ends_inbound p i dr = ok true ↔
      ((i.ended = true ∧ (i.holds_bytes = false ∨ i.incomplete = true)) ∧
        (p = .Bidirectional ∨ p = .OutboundClosed ∨ (p = .InboundClosed ∧ dr = false))) := by
  obtain ⟨e, h, c⟩ := i
  unfold tls.tls_phase.TlsPhase.ends_inbound tls.tls_transport_input.TlsTransportInput.is_depleted
    tls.tls_transport_input.TlsTransportInput.needs_bytes
  cases p <;> cases e <;> cases h <;> cases c <;> cases dr <;> simp

/- Informal: while a complete record is held, no phase closes the inbound side, so no truncation comes before
that record (`TlsGraphStage.scala:350-351`, `512-522`). -/
theorem tls_complete_record_keeps_inbound_open (p : tls.tls_phase.TlsPhase)
    (i : tls.tls_transport_input.TlsTransportInput) (dr : Bool)
    (held : i.holds_bytes = true) (complete : i.incomplete = false) :
    tls.tls_phase.TlsPhase.ends_inbound p i dr = ok false := by
  obtain ⟨e, h, c⟩ := i
  simp only at held complete
  subst held complete
  unfold tls.tls_phase.TlsPhase.ends_inbound tls.tls_transport_input.TlsTransportInput.is_depleted
    tls.tls_transport_input.TlsTransportInput.needs_bytes
  cases p <;> cases e <;> cases dr <;> simp

/- Informal: an answer of the engine waits for a turn of its own exactly in a flush, behind a completed
plaintext input whose `close_notify` the engine still owes, and in a drain of accepted plaintext
(`TlsGraphStage.scala:246-248`, `256-261`, `398-417`). -/
theorem tls_wraps_in_own_turn_iff (p : tls.tls_phase.TlsPhase) (owed dr : Bool) :
    tls.tls_phase.TlsPhase.wraps_in_own_turn p owed dr = ok true ↔
      (p = .FlushingOutbound ∨ (p = .OutboundClosed ∧ owed = true) ∨ (p = .InboundClosed ∧ dr = true)) := by
  unfold tls.tls_phase.TlsPhase.wraps_in_own_turn tls.tls_phase.TlsPhase.owes_flush
  cases p <;> cases owed <;> cases dr <;> simp

/- Informal: plaintext reaches the user exactly when the plaintext output is open and the stage does not wait for
the peer (`TlsGraphStage.scala:250-254`, `384`, `507`). -/
theorem tls_delivers_plaintext_iff (p : tls.tls_phase.TlsPhase) (uc : Bool) :
    tls.tls_phase.TlsPhase.delivers_plaintext p uc = ok true ↔ (p ≠ .AwaitingClose ∧ uc = false) := by
  unfold tls.tls_phase.TlsPhase.delivers_plaintext
  cases p <;> cases uc <;> simp

/- Informal: behind a cancel of the plaintext output the outbound side stays open for more plaintext exactly when
only the inbound side was closed already, or when both sides were open and the cancel is ignored or accepted
plaintext drains (`TlsGraphStage.scala:359-368`). -/
theorem tls_plaintext_cancel_keeps_outbound_open_iff (p : tls.tls_phase.TlsPhase) (ig dr tc : Bool) :
    tls.tls_phase.TlsPhase.after_plaintext_cancel p ig dr tc = ok .InboundClosed ↔
      (p = .InboundClosed ∨ (p = .Bidirectional ∧ (ig = true ∨ dr = true))) := by
  unfold tls.tls_phase.TlsPhase.after_plaintext_cancel
  cases p <;> cases ig <;> cases dr <;> cases tc <;> simp

/- Informal: a cancel of the plaintext output leads to a flush exactly when one runs, when it is the second signal
behind a completed plaintext input, or when nothing keeps the open outbound side
(`TlsGraphStage.scala:359-373`). -/
theorem tls_plaintext_cancel_flushes_iff (p : tls.tls_phase.TlsPhase) (ig dr tc : Bool) :
    tls.tls_phase.TlsPhase.after_plaintext_cancel p ig dr tc = ok .FlushingOutbound ↔
      (p = .FlushingOutbound ∨ p = .OutboundClosed ∨ (p = .Bidirectional ∧ ig = false ∧ dr = false)) := by
  unfold tls.tls_phase.TlsPhase.after_plaintext_cancel
  cases p <;> cases ig <;> cases dr <;> cases tc <;> simp

/- Informal: a cancel of the plaintext output completes the session exactly when it was completed, or when the
stage waits for the peer and the transport output is cancelled as well (`TlsGraphStage.scala:1237-1240`). -/
theorem tls_plaintext_cancel_completes_iff (p : tls.tls_phase.TlsPhase) (ig dr tc : Bool) :
    tls.tls_phase.TlsPhase.after_plaintext_cancel p ig dr tc = ok .Completed ↔
      (p = .Completed ∨ (p = .AwaitingClose ∧ tc = true)) := by
  unfold tls.tls_phase.TlsPhase.after_plaintext_cancel
  cases p <;> cases ig <;> cases dr <;> cases tc <;> simp

/- Informal: the wait for the peer goes on behind a cancel of the plaintext output exactly when it ran already and
the transport output is open; the cancel never starts it (`TlsGraphStage.scala:1237-1240`). -/
theorem tls_plaintext_cancel_waits_iff (p : tls.tls_phase.TlsPhase) (ig dr tc : Bool) :
    tls.tls_phase.TlsPhase.after_plaintext_cancel p ig dr tc = ok .AwaitingClose ↔ (p = .AwaitingClose ∧ tc = false) := by
  unfold tls.tls_phase.TlsPhase.after_plaintext_cancel
  cases p <;> cases ig <;> cases dr <;> cases tc <;> simp

/- Informal: a cancel of the plaintext output never stands for one of the transport output, and does not undo one
(`TlsGraphStage.scala:1231-1240`). -/
theorem tls_plaintext_cancel_keeps_transport_cancel_iff (p : tls.tls_phase.TlsPhase) (ig dr tc : Bool) :
    tls.tls_phase.TlsPhase.after_plaintext_cancel p ig dr tc = ok .TransportOutputCancelled ↔ p = .TransportOutputCancelled := by
  unfold tls.tls_phase.TlsPhase.after_plaintext_cancel
  cases p <;> cases ig <;> cases dr <;> cases tc <;> simp

/- Informal: a cancel of the transport output leaves the stage waiting for the peer exactly when it waits already
and the plaintext output is open (`TlsGraphStage.scala:1234-1236`). -/
theorem tls_transport_cancel_waits_iff (p : tls.tls_phase.TlsPhase) (uc : Bool) :
    tls.tls_phase.TlsPhase.after_transport_cancel p uc = ok .AwaitingClose ↔ (p = .AwaitingClose ∧ uc = false) := by
  unfold tls.tls_phase.TlsPhase.after_transport_cancel
  cases p <;> cases uc <;> simp

/- Informal: a cancel of the transport output leaves a completed session completed and completes no other one by
itself (`TlsGraphStage.scala:1230-1236`). -/
theorem tls_transport_cancel_keeps_completed_iff (p : tls.tls_phase.TlsPhase) (uc : Bool) :
    tls.tls_phase.TlsPhase.after_transport_cancel p uc = ok .Completed ↔ p = .Completed := by
  unfold tls.tls_phase.TlsPhase.after_transport_cancel
  cases p <;> cases uc <;> simp

/- Informal: in every other case a cancel of the transport output ends the session
(`TlsGraphStage.scala:1230-1236`). -/
theorem tls_transport_cancel_ends_session_iff (p : tls.tls_phase.TlsPhase) (uc : Bool) :
    tls.tls_phase.TlsPhase.after_transport_cancel p uc = ok .TransportOutputCancelled ↔
      (p ≠ .Completed ∧ (p = .AwaitingClose → uc = true)) := by
  unfold tls.tls_phase.TlsPhase.after_transport_cancel
  cases p <;> cases uc <;> simp

end StreamDomain.Proofs
