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

//! Internal actor reference SPI and type-erased implementations.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.ActorRefImpl`.

mod actor_ref_impl;
mod any_actor_ref;
mod erased_message;
mod ignore_ref;
mod narrow_ref;
mod nothing_ref;
mod upcast_ref;

pub use actor_ref_impl::ActorRefImpl;
pub(crate) use any_actor_ref::AnyActorRef;
pub use erased_message::ErasedMessage;
pub(crate) use ignore_ref::IgnoreRef;
pub(crate) use narrow_ref::NarrowRef;
pub(crate) use nothing_ref::NothingRef;
pub(crate) use upcast_ref::UpcastRef;
