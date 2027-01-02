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

//! Consolidated integration test harness for `fraktor-testkit`.

mod calling_thread_cross_thread_stress_test;
mod coroner_spec;
mod default_timeout_spec;
mod event_filter_await_done_test;
mod event_filter_null_message_test;
mod event_filter_occurrences_test;
mod event_filter_of_type_test;
mod event_filter_pattern_test;
mod event_filter_subclass_test;
mod explicitly_triggered_scheduler_spec;
mod file_descriptor_metric_set_spec;
mod implicit_sender_spec;
mod injected_scheduler_timers_spec;
mod library_extension_from_another_crate_test;
mod metrics_kit_edge_case_test;
mod metrics_kit_overlapping_reports_test;
mod metrics_kit_property_test;
mod metrics_kit_review_followup_test;
mod metrics_kit_spec;
mod pekko_spec_spec;
mod test_actor_cell_semantics_test;
mod test_actor_ref_child_stop_order_test;
mod test_actor_ref_lock_free_test;
mod test_actor_ref_non_actor_supervisor_test;
mod test_actor_ref_property_test;
mod test_actor_ref_receive_drop_test;
mod test_actor_ref_spec;
mod test_actor_ref_watch_test;
mod test_actors_spec;
mod test_event_listener_spec;
mod test_fsm_ref_held_decision_test;
mod test_fsm_ref_property_test;
mod test_fsm_ref_regression_test;
mod test_fsm_ref_scheduler_settings_test;
mod test_fsm_ref_spec;
mod test_kit_api_test;
mod test_probe_spec;
mod test_time_contract;
mod test_time_spec;
mod wait_latency_bench;
