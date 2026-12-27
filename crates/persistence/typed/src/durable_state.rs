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

//! Command handlers that return the effect to run, over a [`StateSourcedEffector`].
//!
//! [`DurableStateBehavior`] has no persistence of its own. Recovery, writes, revisions and the commands
//! that wait for them are those of the effector.
//!
//! [`StateSourcedEffector`]: crate::state::StateSourcedEffector

mod durable_state_behavior;
mod effect;
mod effect_builder;
mod effect_runner;
mod reply_effect;
mod reply_effect_with_stop;

pub use durable_state_behavior::DurableStateBehavior;
pub use effect::Effect;
pub use effect_builder::EffectBuilder;
pub use reply_effect::ReplyEffect;
pub use reply_effect_with_stop::ReplyEffectWithStop;
