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

//! Tokio runtime context adapters for [`JournalPort`](fraktor_persistence_port::journal::JournalPort)
//! and [`SnapshotStorePort`](fraktor_persistence_port::snapshot::SnapshotStorePort) plugins running
//! as actors under [`Persistence`](fraktor_persistence_kernel::extension::Persistence) (#2587, #2799).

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

mod entered;
mod plugin;
mod plugin_workers;
mod port_task;
mod tokio_journal;
mod tokio_plugin_executor;
mod tokio_port_future;
mod tokio_snapshot_store;

pub use tokio_journal::TokioJournal;
pub use tokio_plugin_executor::TokioPluginExecutor;
pub use tokio_port_future::TokioPortFuture;
pub use tokio_snapshot_store::TokioSnapshotStore;
