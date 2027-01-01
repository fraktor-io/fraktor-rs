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

//! Replays of the persistence specs through `quint-connect`.

mod accepted_work_test;
mod all_routes;
mod all_routes_test;
mod at_least_once_delivery_destination_mbt_test;
mod at_least_once_delivery_lifecycle_mbt_test;
mod batched_replay;
mod classic_eventsourced_mbt_test;
mod compare_test;
mod discarded_save;
mod durable_state_store_registry_mbt_test;
mod event_adapters_mbt_test;
mod full_mailbox;
mod gated_store;
mod holding_mailbox;
mod inmem_journal_mbt_test;
mod journal_actor;
mod led_replay;
mod leftover_drop;
mod manual_system;
mod mbt_support_test;
mod named_values;
mod observed_refusals;
mod panicking_hooks_mbt_test;
mod persistence_domain_judgments_mbt_test;
mod persistence_effector_mbt_test;
mod persistence_plugin_lookup_mbt_test;
mod persistence_plugin_termination_mbt_test;
mod persistence_plugins_mbt_test;
mod persistence_port_future_mbt_test;
mod persistence_read_journal_port_mbt_test;
mod persistence_replay_budget_mbt_test;
mod persistence_replay_filter_mbt_test;
mod persistence_snapshot_port_mbt_test;
mod persistence_state_and_delivery_mbt_test;
mod persistence_state_error_mbt_test;
mod persistence_state_port_mbt_test;
mod plugin_breaker;
mod plugin_drop;
mod port_route;
mod recovery_limit_mbt_test;
mod recovery_permitter_mbt_test;
mod recovery_snapshot_requests_mbt_test;
mod setup_drop_mbt_test;
mod snapshot_store_mbt_test;
mod unhandled_command_mbt_test;
