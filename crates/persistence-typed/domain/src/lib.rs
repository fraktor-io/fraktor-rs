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

//! Pure value objects and side-effect-free judgments of typed persistence (#940, #3410).
//!
//! The classic and query judgments live in `fraktor-persistence-kernel-domain`. This crate depends
//! on no other crate and builds without `std`, so its judgments can be translated to Lean 4 with Charon
//! and Aeneas. Only the identifiers in [`identity`] use `alloc`.

#![no_std]

extern crate alloc;

pub mod durable_state;
pub mod effector;
pub mod event_sourcing;
pub mod identity;
pub mod journal_failure;
mod persistence_mode;
pub mod state_effector;
mod state_revision;

pub use persistence_mode::PersistenceMode;
pub use state_revision::StateRevision;
