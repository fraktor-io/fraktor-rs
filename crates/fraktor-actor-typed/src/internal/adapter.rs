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
mod ask_completion;
#[cfg(not(feature = "blocking-api"))]
mod ask_slot;
#[cfg(not(feature = "blocking-api"))]
mod ask_timeout_task;
mod carried_message;
mod carried_slot;
mod classic_message_ref;
mod classic_ref;
mod deferred_piped_run;
mod erased_classic_ref;
mod erased_watch_message;
mod kernel_actor_logger;
mod kernel_actor_system_view;
mod lent_message;
mod parked_run;
mod pending_supervisor_signals;
mod pipe_handles;
mod pipe_handles_release_guard;
mod pipe_poll_actor;
mod pipe_to_self_poller;
mod pipe_to_self_poller_id;
mod poll_piped;
mod supervision_records;
mod supervision_registry;
mod system_actor_logger;
mod typed_children;

pub(crate) use actor_adapter::ActorAdapter;
pub(crate) use actor_adapter_state::ActorAdapterState;
pub(crate) use actor_context_adapter::ActorContextAdapter;
pub(crate) use adapt_message::AdaptMessage;
pub(crate) use adapt_with_registered_message_adapter::AdaptWithRegisteredMessageAdapter;
#[cfg(not(feature = "blocking-api"))]
pub(crate) use ask_completion::AskCompletion;
#[cfg(not(feature = "blocking-api"))]
pub(crate) use ask_slot::AskSlot;
#[cfg(not(feature = "blocking-api"))]
pub(crate) use ask_timeout_task::AskTimeoutTask;
pub(crate) use carried_message::CarriedMessage;
pub(crate) use carried_slot::CarriedSlot;
pub(crate) use classic_message_ref::ClassicMessageRef;
pub(crate) use classic_ref::ClassicRef;
pub(crate) use deferred_piped_run::DeferredPipedRun;
pub(crate) use erased_classic_ref::ErasedClassicRef;
pub(crate) use erased_watch_message::ErasedWatchMessage;
pub(crate) use kernel_actor_logger::KernelActorLogger;
pub(crate) use kernel_actor_system_view::KernelActorSystemView;
pub(crate) use lent_message::LentMessage;
pub(crate) use parked_run::ParkedRun;
pub(crate) use pending_supervisor_signals::PendingSupervisorSignals;
pub(crate) use pipe_handles::PipeHandles;
pub(crate) use pipe_handles_release_guard::PipeHandlesReleaseGuard;
pub(crate) use pipe_poll_actor::PipePollActor;
pub(crate) use pipe_to_self_poller::PipeToSelfPoller;
pub(crate) use pipe_to_self_poller_id::PipeToSelfPollerId;
pub(crate) use poll_piped::PollPiped;
pub(crate) use supervision_records::SupervisionRecords;
pub(crate) use supervision_registry::SupervisionRegistry;
pub(crate) use system_actor_logger::SystemActorLogger;
pub(crate) use typed_children::TypedChildren;
