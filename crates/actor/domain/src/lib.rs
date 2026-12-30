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

//! The value objects and side-effect-free judgments of the actor kernel.
//!
//! The kernel keeps the locks, the state that changes over time, the
//! concurrency and the I/O, and calls the judgments here to decide. This crate
//! holds only plain values and functions on them, depends on no other crate,
//! and builds without std. It uses `alloc` for owned domain values. Charon and
//! Aeneas translate its judgments to Lean for verification (#1760).

#![no_std]

extern crate alloc;

pub mod actor;
pub mod actor_system;
pub mod bytes;
pub mod collections;
pub mod dispatch;
pub mod dns;
pub mod event;
pub mod executor;
pub mod extension;
pub mod fsm;
pub mod io;
pub mod pattern;
pub mod receive_timeout;
pub mod routing;
pub mod serialization;
pub mod supervision;
pub mod timing;
pub mod version;
