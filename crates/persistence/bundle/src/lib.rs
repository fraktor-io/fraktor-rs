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

//! User-facing persistence bundle wiring `std` and `tokio` storage plugins into
//! [`PersistenceSetup`](fraktor_persistence_kernel::extension::PersistenceSetup) (#886, #2587,
//! #2799).

#![cfg_attr(not(feature = "std"), no_std)]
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

#[cfg(feature = "config")]
extern crate alloc;
#[cfg(test)]
extern crate fraktor_actor as _;

/// Bundled `fraktor.persistence.*` reference configuration derived from Apache Pekko v2.0.0
/// `persistence/src/main/resources/reference.conf` (#1029).
#[cfg(feature = "config")]
pub const REFERENCE_CONF: &str = include_str!("../reference.conf");

#[cfg(feature = "config")]
pub mod config;

#[cfg(feature = "std")]
mod persistence_bundle;

#[cfg(feature = "std")]
pub use persistence_bundle::PersistenceBundle;
