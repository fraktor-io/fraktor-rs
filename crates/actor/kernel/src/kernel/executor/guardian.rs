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

//! The lifecycle of the built-in guardians and the registration of temporary actors.

mod guardian_watches;
mod system_lifecycle;
#[cfg(feature = "blocking-api")]
mod temp_actor_registration;
mod user_guardian_sender_generation;
mod user_guardian_watch_delivery;

pub(crate) use guardian_watches::GuardianWatches;
pub(super) use system_lifecycle::{Guardian, SystemGuardianPhase, SystemLifecycle, TerminationOrder};
#[cfg(feature = "blocking-api")]
pub(crate) use temp_actor_registration::TempActorRegistration;
pub(super) use user_guardian_sender_generation::UserGuardianSenderGeneration;
pub(super) use user_guardian_watch_delivery::UserGuardianWatchDelivery;
