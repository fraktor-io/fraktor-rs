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

//! Internal implementation modules for typed actors.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal` package.

pub mod actor_ref;
pub(crate) mod adapter;
pub(crate) mod behavior;
pub mod context;
mod misc_message_serializer;
pub mod receptionist;
pub mod routing;
pub mod supervision;
pub mod timer;
mod user_drop;
mod user_slot;
mod user_value;

pub(crate) use misc_message_serializer::MiscMessageSerializer;
pub(crate) use user_drop::UserDrop;
pub(crate) use user_slot::UserSlot;
pub(crate) use user_value::UserValue;
