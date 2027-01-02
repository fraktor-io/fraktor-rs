// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays of the stream specs through `quint-connect`.

extern crate fraktor_actor;

mod abandoned_owner;
mod accumulator_probe;
mod actor_graph_interpreter_driver_lifecycle_mbt_test;
mod actor_graph_interpreter_driver_mbt_test;
mod actor_ref_materializer_supervisor_mbt_test;
mod async_input_events_mbt_test;
mod async_owner;
mod blocking_io_dispatcher_mbt_test;
mod boundary_stages;
mod bounded_queue_mbt_test;
mod brittle_value;
mod broadcast_hub_mbt_test;
mod buffer_owner;
mod child_process;
mod cloned_value_test;
mod closing_push_order_mbt_test;
mod collect_first_while_mbt_test;
mod compare_test;
mod concat_all_lazy_mbt_test;
mod connection_cell_mbt_test;
mod curious_element;
mod drive;
mod drop_repeated_mbt_test;
mod drop_waker;
mod dsl_materialization_mbt_test;
mod eager_future_sink_mbt_test;
mod element_batch_ownership_mbt_test;
mod element_blocks;
mod element_selection_mbt_test;
mod fanout_publisher_sink_mbt_test;
mod fanout_rejection_mbt_test;
mod fanout_ring_buffer_mbt_test;
mod filter_mbt_test;
mod flat_map_concat_mbt_test;
mod flatten_stage_mbt_test;
mod flow_bench;
mod flow_with_context_supervision_mbt_test;
mod foreach_async_sink_mbt_test;
mod foreach_sink_mbt_test;
mod from_materializer_mbt_test;
mod gated_executor;
mod gated_executor_test;
mod graph_interpreter_abort_mbt_test;
mod graph_interpreter_active_stage_mbt_test;
mod graph_interpreter_hoisted_catch_mbt_test;
mod graph_mat_value_mbt_test;
mod grouped_weighted_mbt_test;
mod held_scheduler;
mod held_threads;
mod hosted_boundary;
mod hosted_island;
mod hub_audience;
mod idle_timeout_bidi_mbt_test;
mod inner_sources;
mod input_stream_sink_mbt_test;
mod input_stream_source_mbt_test;
mod interleave_all_mbt_test;
mod io_tls_mbt_test;
mod io_tls_session_test;
mod io_tls_threads_test;
mod kill_switch_bidi_mbt_test;
mod last_reduce_sink_mbt_test;
mod lazy_source_mbt_test;
mod limit_weighted_mbt_test;
mod limited_bench;
mod linear_transform_fold_mbt_test;
mod log_records;
mod map_async_user_panic_mbt_test;
mod map_concat_mbt_test;
mod map_null_element_mbt_test;
mod marked_value;
mod materializer_guardian_failure_mbt_test;
mod materializer_shutdown_race_mbt_test;
mod mbt_support_test;
mod merge_hub_mbt_test;
mod merge_preferred_mbt_test;
mod nested_from_materializer_mbt_test;
mod never_source_mbt_test;
mod operator_bench;
mod output_stream_sink_mbt_test;
mod output_stream_source_mbt_test;
mod owned_graph;
mod partition_hub_mbt_test;
mod passed_over_answers;
mod passed_over_messages;
mod passed_over_operators;
mod passed_over_ports;
mod passed_over_site;
mod passed_over_supervised;
mod passed_over_value_mbt_test;
mod passed_over_value_test;
mod port_protocol_mbt_test;
mod port_user;
mod queue_bench;
mod rate_buffer_ops_mbt_test;
mod recover_with_future_mbt_test;
mod releasing_boundaries;
mod releasing_junctions;
mod releasing_operators;
mod releasing_stages;
mod replay;
mod restart_backoff_mbt_test;
mod resting_system;
mod retry_flow_mbt_test;
mod ring_buffer_readers_mbt_test;
mod scan_partitioned_user_panic_mbt_test;
mod seen_bench;
mod seq_sink_mbt_test;
mod single_value_release_mbt_test;
mod single_value_release_test;
mod single_value_stages;
mod sink_combinators_mbt_test;
mod sink_on_complete_mbt_test;
mod sink_value_clone_mbt_test;
mod source_as_subscriber_mbt_test;
mod source_finders_mbt_test;
mod source_queue_mbt_test;
mod source_sink_mbt_test;
mod split_bench;
mod split_handover_mbt_test;
mod stage_actor_cell_test;
mod stage_emit_callback_mbt_test;
mod stage_emit_multiple_mbt_test;
mod stage_error_log_mbt_test;
mod stage_handler_check_mbt_test;
mod stage_read_n_mbt_test;
mod stage_release_mbt_test;
mod stage_stop_order_mbt_test;
mod stage_timer_cadence_mbt_test;
mod stage_timer_release_mbt_test;
mod stage_timer_release_test;
mod stage_timer_tasks_test;
mod started_supervisor;
mod stateful_map_concat_mbt_test;
mod stateful_map_mbt_test;
mod step_executor;
mod stream_buffer_release_mbt_test;
mod stream_buffer_release_test;
mod stream_lock_cell_mbt_test;
mod stream_snapshot_collection_mbt_test;
mod stream_sub_fusing_boundary_mbt_test;
mod stream_supervisor_hierarchy_mbt_test;
mod sub_flow_group_by_mbt_test;
mod substream_consumer;
mod substream_contract_mbt_test;
mod substream_edges_test;
mod substream_groupby_split_mbt_test;
mod substream_probe;
mod supervised_bench;
mod supervisor_cell_wait_mbt_test;
mod switch_map_mbt_test;
mod system_materializer_guardian_mbt_test;
mod system_materializer_start_test;
mod take_while_mbt_test;
mod test_time;
mod tick_source_mbt_test;
mod time_window_mbt_test;
mod timer_numbers_mbt_test;
mod traversal_phase_island_mbt_test;
mod traversal_subscription_rollback_mbt_test;
mod unbatched_input_boundary_mbt_test;
mod unfold_resource_detached_cleanup_mbt_test;
mod unzip_with_mbt_test;
mod user_value_release_mbt_test;
mod user_value_release_test;
mod via_identity_mbt_test;
mod wire_tap_mbt_test;
mod with_context_log_mbt_test;
mod with_context_side_sink_mbt_test;
mod with_context_throttle_mbt_test;
mod zip_latest_with_mbt_test;
mod zip_n_mbt_test;
mod zip_with_mbt_test;
