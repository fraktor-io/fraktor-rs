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
#![deny(missing_docs, clippy::missing_safety_doc, clippy::missing_errors_doc, clippy::missing_panics_doc)]

pub mod at_least_once_delivery;
mod durable_state_revision;
pub mod effector;
pub mod event_sourcing;
pub mod journal;
pub mod journal_failure;
mod persistence_mode;
pub mod slice;
pub mod state_effector;

pub use durable_state_revision::DurableStateRevision;
pub use persistence_mode::PersistenceMode;
