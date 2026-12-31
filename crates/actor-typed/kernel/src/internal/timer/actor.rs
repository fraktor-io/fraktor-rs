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

//! The timers of one typed actor: each active timer, the per-actor timer
//! table, and the handle the actor runs them through.
//!
//! Mirrors `TimerSchedulerImpl`, its `Timer` and its `TimerMode`.

mod key_claim;
mod open_claim;
mod table;
mod timer;
mod timers;
mod timers_handle;

pub(crate) use key_claim::KeyClaim;
pub(crate) use open_claim::OpenClaim;
pub(crate) use table::TimerTable;
pub(crate) use timer::ActorTimer;
pub(crate) use timers::ActorTimers;
pub(crate) use timers_handle::ActorTimersHandle;
