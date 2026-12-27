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

//! Tokio asynchronous adaptors for the Artery remote port traits (#447).

#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

pub mod tcp;

mod tokio_bind_config;
mod tokio_bind_config_error;
mod tokio_remote_clock;
mod tokio_transport_error;
mod tokio_transport_kind;

pub use tokio_bind_config::TokioBindConfig;
pub use tokio_bind_config_error::TokioBindConfigError;
pub use tokio_remote_clock::TokioRemoteClock;
pub use tokio_transport_error::TokioTransportError;
pub use tokio_transport_kind::TokioTransportKind;
