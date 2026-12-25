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

//! What the provider of the actor references decides (`ActorRefProvider.scala`).

mod bubble_walker_action;
mod bubble_walker_state;
mod system_guardian_action;
mod system_guardian_event;
mod system_guardian_phase;

pub use bubble_walker_action::BubbleWalkerAction;
pub use bubble_walker_state::BubbleWalkerState;
pub use system_guardian_action::SystemGuardianAction;
pub use system_guardian_event::SystemGuardianEvent;
pub use system_guardian_phase::SystemGuardianPhase;
