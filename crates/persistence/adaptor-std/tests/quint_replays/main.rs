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

//! Replays of the persistence specs on the standard-library driver and journals through `quint-connect`.

mod event_storage_tag_query_mbt_test;
mod expectation_budget_mbt_test;
mod journal_operation_drop_mbt_test;
mod local_snapshot_store_load_mbt_test;
mod mbt_support_test;
mod persisted_expectation_mbt_test;
mod persistence_file_plugin_release_mbt_test;
mod persistence_file_store_parallel_mbt_test;
mod persistence_file_store_refused_mbt_test;
mod persistence_journal_plugin_mbt_test;
mod processing_policy_mbt_test;
mod snapshot_recovery_mbt_test;
