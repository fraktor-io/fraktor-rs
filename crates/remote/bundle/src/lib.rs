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

//! User-facing remote bundle wiring std and Tokio adaptors with the remote kernel (#447).

#![cfg_attr(not(feature = "std"), no_std)]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

#[cfg(feature = "config")]
extern crate alloc;

#[cfg(feature = "config")]
mod protobuf_type_registry_config_ext;
#[cfg(feature = "std")]
mod std_remote_bundle;
#[cfg(test)]
mod tests;
#[cfg(feature = "tokio")]
mod tokio_remote_bundle;

#[cfg(feature = "config")]
pub use protobuf_type_registry_config_ext::ProtobufTypeRegistryConfigExt;
#[cfg(feature = "std")]
pub use std_remote_bundle::StdRemoteBundle;
#[cfg(feature = "tokio")]
pub use tokio_remote_bundle::TokioRemoteBundle;
