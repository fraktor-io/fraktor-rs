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

//! The layer that runs typed behaviors as actors of the kernel.
//!
//! Mirrors Pekko's `org.apache.pekko.actor.typed.internal.adapter`: a typed
//! actor is a kernel actor that interprets its behavior, its context wraps
//! the kernel's context, and its reference wraps the kernel's reference.

mod actor_adapter;
mod actor_adapter_state;
mod actor_context_adapter;
mod adapt_message;
mod adapt_with_registered_message_adapter;
#[cfg(not(feature = "blocking-api"))]
pub(crate) mod ask;
pub(crate) mod carried;
pub(crate) mod classic;
mod erased_watch_message;
mod kernel_actor_system_view;
pub(crate) mod logger;
pub(crate) mod pipe;
pub(crate) mod supervision;
mod typed_children;

pub(crate) use actor_adapter::ActorAdapter;
pub(crate) use actor_adapter_state::ActorAdapterState;
pub(crate) use actor_context_adapter::ActorContextAdapter;
pub(crate) use adapt_message::AdaptMessage;
pub(crate) use adapt_with_registered_message_adapter::AdaptWithRegisteredMessageAdapter;
pub(crate) use erased_watch_message::ErasedWatchMessage;
pub(crate) use kernel_actor_system_view::KernelActorSystemView;
pub(crate) use typed_children::TypedChildren;
