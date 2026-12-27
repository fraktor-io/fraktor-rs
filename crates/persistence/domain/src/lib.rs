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

//! Pure value objects and side-effect-free judgments of fraktor-rs persistence (#940).
//!
//! This crate depends on no other crate and builds without `std` or `alloc`, so the
//! whole crate can be translated to Lean 4 with Charon and Aeneas.

#![no_std]

pub mod at_least_once_delivery;
pub mod durable_state;
mod durable_state_revision;
pub mod effector;
pub mod event_sourcing;
pub mod journal;
pub mod journal_failure;
mod persistence_id_name;
mod persistence_id_scan;
mod persistence_mode;
pub mod plugin_drain;
mod query_cursor;
pub mod slice;
pub mod state_effector;
mod time_uuid;

pub use durable_state_revision::DurableStateRevision;
pub use persistence_id_name::is_persistence_id;
pub use persistence_id_scan::PersistenceIdScan;
pub use persistence_mode::PersistenceMode;
pub use query_cursor::QueryCursor;
pub use time_uuid::TimeUuid;
