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

//! Pure value objects and side-effect-free judgments of fraktor-rs persistence (#940).
//!
//! This crate depends on no other crate and builds without `std` or `alloc`, so the
//! whole crate can be translated to Lean 4 with Charon and Aeneas.

#![no_std]

mod durable_state_revision;
pub mod event_sourcing;

pub use durable_state_revision::DurableStateRevision;
