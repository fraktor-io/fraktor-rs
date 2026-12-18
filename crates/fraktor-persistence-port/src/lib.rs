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

//! Sans-IO non-blocking plugin SPI and plugin registry contracts for persistence (#886, #941).
//!
//! This crate is `#![no_std]` with `alloc` and zero Cargo dependencies. It defines the
//! executor-free completion-callback boundary (`PortCompletion`), the type-safe `plugin_id`
//! registry (`PersistencePluginId`, `PersistencePluginRegistry`), and the four persistence
//! plugin ports (`JournalPort`, `SnapshotStorePort`, `DurableStateStorePort`, `ReadJournalPort`).

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

extern crate alloc;

mod durable_state_error;
mod durable_state_record;
mod durable_state_store_port;
mod journal_error;
mod journal_port;
mod journal_record;
mod journal_write_batch;
mod persistence_plugin_id;
mod persistence_plugin_registry;
mod port_completion;
mod read_journal_change;
mod read_journal_envelope;
mod read_journal_error;
mod read_journal_offset;
mod read_journal_port;
mod snapshot_error;
mod snapshot_record;
mod snapshot_selection;
mod snapshot_store_port;

pub use durable_state_error::DurableStateError;
pub use durable_state_record::DurableStateRecord;
pub use durable_state_store_port::DurableStateStorePort;
pub use journal_error::JournalError;
pub use journal_port::JournalPort;
pub use journal_record::JournalRecord;
pub use journal_write_batch::JournalWriteBatch;
pub use persistence_plugin_id::PersistencePluginId;
pub use persistence_plugin_registry::PersistencePluginRegistry;
pub use port_completion::PortCompletion;
pub use read_journal_change::ReadJournalChange;
pub use read_journal_envelope::ReadJournalEnvelope;
pub use read_journal_error::ReadJournalError;
pub use read_journal_offset::ReadJournalOffset;
pub use read_journal_port::ReadJournalPort;
pub use snapshot_error::SnapshotError;
pub use snapshot_record::SnapshotRecord;
pub use snapshot_selection::SnapshotSelection;
pub use snapshot_store_port::SnapshotStorePort;
