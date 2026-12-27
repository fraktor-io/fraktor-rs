// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Typed actors on top of the fraktor kernel.
//!
//! Mirrors Pekko's actor-typed module. An actor is described by a
//! [`behavior::Behavior`] that handles messages of one type, and is addressed
//! through an [`actor_ref::ActorRef`] that only accepts that type.

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;

pub mod actor_ref;
pub mod actor_system;
pub mod adapter;
pub mod behavior;
pub mod context;
pub mod delivery;
pub mod eventstream;
pub mod extension;
pub mod internal;
pub mod logging;
pub mod pattern;
pub mod props;
pub mod pubsub;
pub mod receptionist;
pub mod routing;
pub mod scheduler;
pub mod spawn_protocol;
pub mod stash;
pub mod timer;
