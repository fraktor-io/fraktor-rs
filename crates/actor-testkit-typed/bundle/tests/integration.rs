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

//! Consolidated integration test harness for `fraktor-testkit-typed`.

mod support {
  mod chat_sample;
  mod dispatching;
  mod mailbox_fill;
  mod promise;
  mod scheduler_clock;
  mod spawner;

  pub(crate) use chat_sample::{
    assert_chat_ends, url_encode, MessagePosted, PostMessage, PublishSessionMessage, RoomCommand, SessionCommand,
    SessionEvent,
  };
  pub(crate) use dispatching::{dispatchers, executors, setup, thread_name};
  pub(crate) use mailbox_fill::{
    assert_mailbox_holds, define_non_blocking_bounded_mailbox, define_single_consumer_only_unbounded_mailbox,
  };
  pub(crate) use promise::Promise;
  pub(crate) use scheduler_clock::{SchedulerClock, SCHEDULER_TICK};
  pub(crate) use spawner::Spawn;
}

mod actor_context_ask_spec;
mod actor_context_ask_test;
mod actor_context_log_real_system_test;
mod actor_context_pipe_to_self_spec;
mod actor_context_pipe_to_self_test;
mod actor_context_real_system_test;
mod actor_context_spec;
mod actor_logging_spec;
mod actor_logging_test;
mod actor_ref_narrow_test;
mod actor_ref_serialization_spec;
mod actor_system_spec;
mod actor_system_test;
mod actor_test_kit_java_test;
mod actor_test_kit_spec;
mod actor_test_kit_test;
mod actor_thread_spec;
mod adaptation_failure_spec;
mod adapter_spec;
mod adapter_test;
mod aggregator_spec;
mod aggregator_test;
mod ask_reply_after_completion_test;
mod ask_spec;
mod async_testing_example_spec;
mod async_testing_example_test;
mod behavior_spec;
mod behavior_test_kit_adapter_ask_test;
mod behavior_test_kit_effect_equality_property_test;
mod behavior_test_kit_effect_test;
mod behavior_test_kit_leftover_drop_test;
mod behavior_test_kit_log_test;
mod behavior_test_kit_pipe_to_self_test;
mod behavior_test_kit_receive_timeout_test;
mod behavior_test_kit_spec;
mod behavior_test_kit_tasks_test;
mod behavior_test_kit_timer_key_test;
mod behavior_test_kit_timer_test;
mod behavior_test_kit_transformed_child_test;
mod bubbling_sample_test;
mod cancel_receive_timeout_spec;
mod classic_actor_system_provider_test;
mod classic_supervising_typed_spec;
mod classic_watching_typed_spec;
mod classic_watching_typed_test;
mod consistent_hashing_logic_test;
mod context_ask_delivery_test;
mod context_ask_failure_test;
mod context_ask_shared_reply_test;
mod context_ask_terminated_test;
mod coordinated_actor_shutdown_spec;
mod deferred_spec;
mod dispatcher_selector_spec;
mod dispatchers_doc_spec;
mod effector_scope_spec;
mod erased_context_access_mbt_test;
mod erased_context_effects_mbt_test;
mod erased_context_stack_mbt_test;
mod event_stream_classic_subscription_test;
mod event_stream_concurrent_reading_test;
mod event_stream_concurrent_unsubscribe_test;
mod event_stream_doc_test;
mod event_stream_failed_send_test;
mod event_stream_full_mailbox_test;
mod event_stream_super_class_doc_test;
mod event_stream_test;
mod execution_context_test;
mod extensions_test;
mod fault_tolerance_doc_spec;
mod fsm_doc_spec;
mod graceful_stop_doc_spec;
mod graceful_stop_spec;
mod group_router_test;
mod guardian_startup_spec;
mod guardian_startup_test;
mod guardian_stop_test;
mod interaction_patterns_ask_with_status_test;
mod interaction_patterns_spec;
mod interaction_patterns_test;
mod intercept_spec;
mod intercept_test;
mod intro_spec;
mod java_builder_equivalents_test;
mod local_actor_ref_provider_log_messages_spec;
mod local_pubsub_spec;
mod local_pubsub_test;
mod local_receptionist_dual_role_spec;
mod local_receptionist_ordering_spec;
mod local_receptionist_spec;
mod log_messages_spec;
mod logger_ops_spec;
mod logging_event_missing_message_test;
mod logging_test_kit_java_test;
mod logging_test_kit_spec;
mod logging_test_kit_test;
mod mailbox_doc_spec;
mod mailbox_doc_test;
mod mailbox_selector_spec;
mod manual_time_spec;
mod manual_timer_example_spec;
mod manual_timer_example_test;
mod message_adapter_spec;
mod message_marker_test;
mod monitor_spec;
mod nested_restart_test;
mod on_signal_spec;
mod oo_intro_spec;
mod or_else_spec;
mod pipe_to_self_dispatcher_test;
mod pipe_to_self_panic_test;
mod pool_router_spec;
mod pool_router_test;
mod props_adapter_spec;
mod props_adapter_typed_system_test;
mod props_spec;
mod receive_partial_spec;
mod receptionist_api_spec;
mod receptionist_setup_test;
mod resolved_actor_ref_delivery_test;
mod restart_signal_log_order_test;
mod restart_stash_capacity_test;
mod restart_stash_other_type_test;
mod restart_stash_test;
mod router_spec;
mod router_test;
mod routers_spec;
mod routers_test;
mod routing_logic_spec;
mod scaladsl_mailbox_selector_spec;
mod scheduler_spec;
mod service_key_serialization_spec;
mod spawn_protocol_doc_spec;
mod spawn_protocol_spec;
mod start_failure_signal_test;
mod stash_buffer_lock_test;
mod stash_buffer_spec;
mod stash_doc_spec;
mod stash_doc_test;
mod stash_spec;
mod stateful_behavior_spec;
mod stop_spec;
mod subscription_test_event_test;
mod supervision_regression_test;
mod supervision_spec;
mod supervisor_signal_order_test;
mod sync_testing_example_spec;
mod sync_testing_example_test;
mod terminated_spec;
mod test_appender_spec;
mod test_probe_fishing_drop_test;
mod test_probe_other_type_test;
mod test_probe_spec;
mod test_probe_test;
mod timer_order_test;
mod timer_refusal_test;
mod timer_spec;
mod transform_messages_spec;
mod try_receive_spec;
mod try_tell_test;
mod typed_actor_context_classic_test;
mod typed_actor_system_spec;
mod typed_ask_request_test;
mod typed_children_sweep_test;
mod typed_classic_adapter_test;
mod typed_pipe_to_self_scheduling_test;
mod typed_supervising_classic_spec;
mod typed_watching_classic_spec;
mod typed_watching_classic_test;
mod unmatched_panic_description_test;
mod unstash_failure_at_hand_test;
mod unstash_failure_test;
mod unstash_pre_restart_failure_test;
mod unstash_signal_target_test;
mod watch_spec;
mod watch_test;
