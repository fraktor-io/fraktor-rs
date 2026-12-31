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

use crate::behavior_test_kit::kept_value::KeptValue;
use crate::behavior_test_kit::stubbed::StubbedActorContext;
use fraktor_actor_typed_kernel::behavior::Behavior;

mod actor_system_stub;
mod actor_thread_guard;
mod adapt_piped;
mod adapt_registered;
mod any_inbox_ref;
mod behavior_test_kit_impl;
mod captured_log_event;
mod controlled_executor;
pub mod effect;
mod effect_queue;
mod function_ref;
mod ignore_ref;
mod inbox_ref;
mod kept_value;
mod message_queue;
mod piped_futures;
mod piped_run_envelope;
mod registered_adapter_ref;
mod reply_inbox;
mod starting_child;
pub mod stubbed;
mod test_inbox;

pub use actor_system_stub::ActorSystemStub;
pub use captured_log_event::CapturedLogEvent;
pub use reply_inbox::ReplyInbox;
pub use test_inbox::TestInbox;

/// Runs a behavior synchronously on the calling thread, one message or signal
/// at a time, without an actor system.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.BehaviorTestKit`.
pub struct BehaviorTestKit<T: 'static> {
  context: StubbedActorContext<T>,
  current: KeptValue<Behavior<T>>,
  returned: KeptValue<Behavior<T>>,
}
