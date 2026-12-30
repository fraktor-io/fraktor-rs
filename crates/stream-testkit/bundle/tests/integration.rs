// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Integration tests of the stream crates, run with the stream testkit.

mod actor_graph_interpreter_spec;
mod aggregate_with_boundary_spec;
mod async_callback_spec;
mod attributes_spec;
mod bidi_flow_spec;
mod bounded_source_queue_spec;
mod cancellation_strategy_spec;
mod chasing_events_spec;
mod collection_sink_spec;
mod coupled_termination_flow_spec;
mod eager_future_sink_spec;
mod expand_into_iter_panic_test;
mod failed_source_spec;
mod fanout_publisher_behavior_spec;
mod fanout_publisher_sink_test;
mod fixed_buffer_spec;
mod flow_batch_spec;
mod flow_batch_weighted_spec;
mod flow_buffer_spec;
mod flow_collect_first_spec;
mod flow_collect_spec;
mod flow_collect_while_spec;
mod flow_conflate_spec;
mod flow_detacher_spec;
mod flow_dispatcher_spec;
mod flow_do_on_cancel_spec;
mod flow_do_on_first_spec;
mod flow_drop_spec;
mod flow_expand_spec;
mod flow_extrapolate_spec;
mod flow_filter_spec;
mod flow_fold_spec;
mod flow_from_future_spec;
mod flow_grouped_adjacent_by_weighted_spec;
mod flow_grouped_weighted_spec;
mod flow_idle_inject_spec;
mod flow_initial_delay_spec;
mod flow_interleave_spec;
mod flow_intersperse_spec;
mod flow_join_spec;
mod flow_kill_switch_spec;
mod flow_limit_spec;
mod flow_limit_weighted_spec;
mod flow_map_async_spec;
mod flow_map_async_unordered_spec;
mod flow_map_concat_spec;
mod flow_map_error_spec;
mod flow_map_spec;
mod flow_monitor_spec;
mod flow_on_complete_spec;
mod flow_on_error_complete_spec;
mod flow_on_error_continue_spec;
mod flow_ops_test;
mod flow_or_else_spec;
mod flow_prefix_and_tail_spec;
mod flow_recover_spec;
mod flow_recover_with_spec;
mod flow_reduce_spec;
mod flow_scan_async_spec;
mod flow_scan_spec;
mod flow_stateful_map_concat_last_elements_test;
mod flow_stateful_map_concat_spec;
mod flow_supervision_spec;
mod flow_switch_spec;
mod flow_take_spec;
mod flow_throttle_spec;
mod flow_watch_termination_spec;
mod flow_wire_tap_spec;
mod flow_with_context_demand_test;
mod flow_with_context_log_spec;
mod flow_with_context_spec;
mod flow_with_context_supervision_test;
mod flow_zip_with_index_spec;
mod from_materialization_spec;
mod fusing_spec;
mod graph_backed_flow_spec;
mod graph_balance_spec;
mod graph_broadcast_spec;
mod graph_concat_spec;
mod graph_interpreter_failure_modes_spec;
mod graph_interpreter_ports_spec;
mod graph_interpreter_spec;
mod graph_interpreter_spec_kit_mbt_test;
mod graph_merge_preferred_spec;
mod graph_merge_prioritized_n_spec;
mod graph_merge_prioritized_spec;
mod graph_merge_spec;
mod graph_ops_integration_spec;
mod graph_partial_spec;
mod graph_partition_spec;
mod graph_seq_sink_mbt_test;
mod graph_stage_logic_spec;
mod graph_stage_timers_spec;
mod graph_terminal_source_mbt_test;
mod graph_unzip_spec;
mod graph_wire_tap_spec;
mod graph_zip_latest_spec;
mod graph_zip_latest_with_spec;
mod graph_zip_n_spec;
mod graph_zip_spec;
mod graph_zip_with_n_spec;
mod head_sink_spec;
mod hub_release_spec;
mod hub_spec;
mod hub_streams;
mod instrumentation_points_spec;
mod interpreter_spec;
mod interpreter_stress_spec;
mod interpreter_supervision_spec;
mod junction_streams;
mod keep_going_stage_spec;
mod last_sink_spec;
mod lazy_source_test;
mod lifecycle_interpreter_spec;
mod maybe_source_spec;
mod merge_hub_release_spec;
mod never_source_spec;
mod partition_hub_release_spec;
mod port_ops_test;
mod probe_time_factor_test;
mod receive_within_test;
mod resizable_multi_reader_ring_buffer_spec;
mod restart_spec;
mod restart_streams;
mod retry_flow_spec;
mod reverse_arrow_spec;
mod runnable_graph_spec;
mod scaladsl_combine;
mod scaladsl_merge_lazy;
mod scaladsl_pub_sub;
mod scaladsl_split;
mod scaladsl_window;
mod script_runner_test;
mod scripted_test;
mod seq_sink_spec;
mod side_sink;
mod sink_fold_spec;
mod sink_foreach_async_spec;
mod source_as_subscriber_test;
mod source_spec;
mod source_with_context_spec;
mod stage_blueprint;
mod stream_dispatcher_spec;
mod stream_future_source_mbt_test;
mod stream_system;
mod stream_test_kit_all_stages_stopped_test;
mod stream_test_kit_spec;
mod sub_inlet_outlet_spec;
mod substream_subscription_timeout_spec;
mod supervision_recovery_regression_test;
mod system_materializer_spec;
mod take_last_sink_spec;
mod test_publisher_subscriber_spec;
mod test_sink_probe_mbt_test;
mod throttle_token_bucket_precondition_test;
mod timeouts_spec;
mod two_streams;
mod virtual_time_system;
mod with_context_usage_spec;
