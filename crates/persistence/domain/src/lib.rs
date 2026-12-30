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

//! Pure value objects and side-effect-free judgments of the classic persistence kernel and of
//! persistence queries (#940, #3410).
//!
//! The typed judgments live in `fraktor-persistence-typed-domain`. This crate depends on no other
//! crate and builds without `std` or `alloc`, so the whole crate can be translated to Lean 4 with
//! Charon and Aeneas.

#![no_std]

pub mod at_least_once_delivery;
mod clear_generation;
mod durable_state_revision;
pub mod effector;
pub mod event_sourcing;
mod expectation_budget;
pub mod journal;
mod offset_sequence;
mod persistence_id_name;
mod persistence_id_scan;
pub mod plugin_drain;
mod plugin_selection;
mod query_cursor;
pub mod slice;
mod time_uuid;

pub use clear_generation::ClearGeneration;
pub use durable_state_revision::DurableStateRevision;
pub use expectation_budget::ExpectationBudget;
pub use offset_sequence::OffsetSequence;
pub use persistence_id_name::is_persistence_id;
pub use persistence_id_scan::PersistenceIdScan;
pub use plugin_selection::PluginSelection;
pub use query_cursor::QueryCursor;
pub use time_uuid::TimeUuid;
