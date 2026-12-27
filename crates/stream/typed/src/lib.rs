// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed stream materializer and actor interop (`pekko-stream-typed`, #81, #257).
//!
//! Provides `no_std` + `alloc` integration between `fraktor-actor-typed` and
//! `fraktor-stream-kernel`, mirroring Apache Pekko v2.0.0 `stream-typed` and
//! typed `Materializer` / `SystemMaterializer` factories.

#![no_std]
#![deny(missing_docs, clippy::missing_safety_doc, clippy::missing_errors_doc, clippy::missing_panics_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
#[cfg(test)]
extern crate std;

pub mod actor_flow;
pub mod actor_sink;
pub mod actor_source;
pub mod materializer;
pub mod pub_sub;
#[cfg(test)]
mod tests;
mod typed_delivery_actor;
