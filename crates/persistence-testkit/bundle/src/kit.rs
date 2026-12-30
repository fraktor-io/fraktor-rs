// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor-backed `PersistenceTestKit` and `SnapshotTestKit` matching Apache Pekko v2.0.0
//! `persistence-testkit` (`PersistenceTestKit.scala`, `SnapshotTestKit.scala`,
//! `PersistenceTestKitPlugin.scala`, `ProcessingPolicy.scala`).

mod durable_state_test_kit_plugin;
mod event_storage;
mod expectation_wait;
mod journal_operation;
mod persistence_test_kit;
mod persistence_test_kit_plugin;
mod persistence_test_kit_settings;
mod policy_stack;
mod processing_policy;
mod processing_result;
mod snapshot_meta;
mod snapshot_operation;
mod snapshot_test_kit;
mod snapshot_test_kit_plugin;
mod store_emulator;
mod test_kit_error;

pub use durable_state_test_kit_plugin::DurableStateTestKitPlugin;
pub use journal_operation::JournalOperation;
pub use persistence_test_kit::PersistenceTestKit;
pub use persistence_test_kit_plugin::PersistenceTestKitPlugin;
pub use persistence_test_kit_settings::PersistenceTestKitSettings;
pub use processing_policy::ProcessingPolicy;
pub use processing_result::ProcessingResult;
pub use snapshot_meta::SnapshotMeta;
pub use snapshot_operation::SnapshotOperation;
pub use snapshot_test_kit::SnapshotTestKit;
pub use snapshot_test_kit_plugin::SnapshotTestKitPlugin;
pub use test_kit_error::TestKitError;
