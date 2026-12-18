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

pub mod durable_state;
pub mod journal;
mod persistence_plugin_id;
mod persistence_plugin_registry;
mod port_completion;
mod port_future;
pub mod read_journal;
pub mod snapshot;

pub use persistence_plugin_id::PersistencePluginId;
pub use persistence_plugin_registry::PersistencePluginRegistry;
pub use port_completion::PortCompletion;
pub use port_future::PortFuture;
