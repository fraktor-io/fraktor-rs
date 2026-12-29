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

//! Reusable third-party Plugin TCK conformance suites for `fraktor-persistence-port` traits (#886, #944).
//!
//! A plugin author adds this crate as a dev-dependency and runs [`JournalTck`], [`SnapshotStoreTck`], and
//! [`DurableStateStoreTck`] against the plugin. In-memory plugins and fault injection are in
//! `fraktor-persistence-testkit`.

#![deny(
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

mod driver;
mod durable_state_store_tck;
mod file_dispatcher;
mod journal_tck;
mod snapshot_store_tck;
mod tck_mode;

pub use driver::drive_port_future;
pub use durable_state_store_tck::DurableStateStoreTck;
pub use file_dispatcher::file_dispatcher;
pub use journal_tck::JournalTck;
pub use snapshot_store_tck::SnapshotStoreTck;
pub use tck_mode::TckMode;
