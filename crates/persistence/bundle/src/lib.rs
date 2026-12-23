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

//! User-facing persistence bundle wiring `std` and `tokio` adaptors into the persistence kernel
//! with zero upstream re-exports (#886, #946).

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

#[cfg(feature = "std")]
mod bundle_error;
#[cfg(feature = "std")]
mod persist_batch_outcome;
#[cfg(feature = "std")]
mod restart_outcome;
#[cfg(feature = "std")]
mod std_persistence_bundle;
#[cfg(feature = "tokio")]
mod tokio_persistence_bundle;

#[cfg(feature = "std")]
pub use bundle_error::BundleError;
#[cfg(feature = "std")]
pub use persist_batch_outcome::PersistBatchOutcome;
#[cfg(feature = "std")]
pub use restart_outcome::RestartOutcome;
#[cfg(feature = "std")]
pub use std_persistence_bundle::StdPersistenceBundle;
#[cfg(feature = "tokio")]
pub use tokio_persistence_bundle::TokioPersistenceBundle;
