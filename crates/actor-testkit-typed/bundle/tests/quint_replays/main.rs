// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays of the typed actor specs through `quint-connect`.

mod actor_adapter_supervision_mbt_test;
mod actor_context_system_stub_mbt_test;
mod assertion_error;
mod assertion_message_drop;
mod behavior_test_kit_tasks_mbt_test;
mod child_end_signal_mbt_test;
mod context_ask_start_mbt_test;
mod context_ask_status_reply_mbt_test;
mod context_execution_context_mbt_test;
mod ending_typed_actor;
mod ending_typed_behavior;
mod failed_restarts;
mod failure_description_mbt_test;
mod failure_log_scene;
mod failure_log_test;
mod frail;
mod guardian_end_mbt_test;
mod guardian_startup_mbt_test;
mod held_scheduler;
mod hosted_provider;
mod kept_deliveries;
mod logging_event_message_mbt_test;
mod message_adaption_failure_mbt_test;
mod other_type_message;
mod pipe_to_self_panic_mbt_test;
mod receptionist_setup_mbt_test;
mod restart_signal_log_order_mbt_test;
mod restart_stash_actor;
mod restart_stash_impl_mbt_test;
mod restart_stash_mbt_test;
mod runs;
mod send_failure_mbt_test;
mod starting_guardian;
mod stubbed_timer_key_reentrancy_mbt_test;
mod supervisor_signal_order_mbt_test;
mod test_kit_queue_drop;
mod timer_start_refusal_mbt_test;
mod typed_actor_adapter_receive_mbt_test;
mod typed_actor_ref_resolver_mbt_test;
mod typed_actor_ref_resolver_test;
mod typed_behavior_drop_mbt_test;
mod typed_behavior_misuse_mbt_test;
mod typed_event_stream_forwarder_mbt_test;
mod typed_failed_start_drop_test;
mod typed_failure_log_drop_mbt_test;
mod typed_group_router_threads_mbt_test;
mod typed_message_drop_mbt_test;
mod typed_message_verification_mbt_test;
mod typed_parent_classic_child_failure_test;
mod typed_pipe_to_self_contract_mbt_test;
mod typed_pipe_to_self_tasks_mbt_test;
mod typed_stateful_behavior_mbt_test;
mod typed_timer_key_reentrancy_mbt_test;
mod typed_timer_key_reentrancy_test;
mod typed_timers_drop_mbt_test;
mod typed_unrun_adaptations_drop_test;
mod typed_unused_values_drop_test;
mod unrun_behavior;
mod waiting_adaptation;
mod waiting_unstash;
mod walks;
mod watch_with_failure_text_mbt_test;
mod worker_pool;
mod worker_pool_test;
mod worker_system;
