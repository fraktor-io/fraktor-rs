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

//! Synchronous testing of a behavior without an actor system.

mod actor_system_stub;
mod actor_thread_guard;
mod adapt_piped;
mod adapt_registered;
mod any_inbox_ref;
mod ask_initiated;
mod behavior_test_kit_value;
mod captured_log_event;
mod effect;
mod effect_queue;
mod function_ref;
mod ignore_ref;
mod inbox_ref;
mod message_adapter;
mod message_queue;
mod piped_futures;
mod piped_run_envelope;
mod receive_timeout_set;
mod registered_adapter_ref;
mod reply_inbox;
mod scheduled;
mod spawned;
mod spawned_adapter;
mod spawned_anonymous;
mod spawned_anonymous_adapter;
mod starting_child;
mod stubbed_actor_context;
mod stubbed_cancellable;
mod stubbed_child;
mod stubbed_logger;
mod stubbed_timer_scheduler;
mod test_inbox;
mod timer_scheduled;
mod watched_with_erased;

pub use actor_system_stub::ActorSystemStub;
pub use ask_initiated::AskInitiated;
pub use behavior_test_kit_value::BehaviorTestKit;
pub use captured_log_event::CapturedLogEvent;
pub use effect::Effect;
pub use message_adapter::MessageAdapter;
pub use receive_timeout_set::ReceiveTimeoutSet;
pub use reply_inbox::ReplyInbox;
pub use scheduled::Scheduled;
pub use spawned::Spawned;
pub use spawned_adapter::SpawnedAdapter;
pub use spawned_anonymous::SpawnedAnonymous;
pub use spawned_anonymous_adapter::SpawnedAnonymousAdapter;
pub use stubbed_actor_context::StubbedActorContext;
pub use test_inbox::TestInbox;
pub use timer_scheduled::TimerScheduled;
pub use watched_with_erased::WatchedWithErased;
