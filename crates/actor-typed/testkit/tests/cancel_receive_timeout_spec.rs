// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/CancelReceiveTimeoutSpec.scala.

use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug)]
enum Command {
  SetAndCancelTimeout,
  Timeout,
  Ping,
}

#[derive(Debug, PartialEq)]
enum Event {
  Done,
  Pong,
}

/// `noopInterceptor`, which deepens the behavior stack so the message passes
/// through the interceptor.
struct NoopInterceptor;

impl BehaviorInterceptor<Command> for NoopInterceptor {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> Result<PartialReceive<Command>, ActorError> {
    target.apply(ctx, message)
  }
}

// A typed actor with receive timeout must "silently discard a stale
// ReceiveTimeout after cancelReceiveTimeout"
// (CancelReceiveTimeoutSpec.scala:60-104).
#[test]
fn a_typed_actor_with_receive_timeout_must_silently_discard_a_stale_receive_timeout_after_cancel_receive_timeout() {
  let kit = ActorTestKit::new("CancelReceiveTimeoutSpec");
  let settings = kit.test_kit_settings();
  let long_timeout = settings.dilated(Duration::from_secs(60 * 60));
  let probe = kit.create_test_probe::<Event>();
  let unhandled = kit.create_unhandled_message_probe();
  let reply = probe.actor_ref().clone();

  let behavior = Behaviors::setup(move |_context: &mut dyn ActorContext<Command>| {
    let reply = reply.clone();
    Behaviors::intercept(
      || NoopInterceptor,
      Behaviors::receive(move |context, command| match command {
        | Command::SetAndCancelTimeout => {
          context.set_receive_timeout(long_timeout, Command::Timeout);
          context.cancel_receive_timeout();
          reply.tell(Event::Done);
          Behaviors::same()
        },
        | Command::Timeout => Behaviors::unhandled(),
        | Command::Ping => {
          reply.tell(Event::Pong);
          Behaviors::same()
        },
      }),
    )
  });
  let actor = kit.spawn(behavior);

  actor.tell(Command::SetAndCancelTimeout);
  probe.expect_message(Event::Done);

  let classic = actor.classic_ref().expect("a local actor");
  classic.tell(ReceiveTimeout::new(settings.dilated(Duration::from_secs(1))), classic.no_sender());

  actor.tell(Command::Ping);
  probe.expect_message(Event::Pong);
  // The stale timeout is dropped before the behavior sees it; a `Timeout`
  // handed to the behavior would be left unhandled and published.
  unhandled.expect_no_message_within(settings.dilated(Duration::from_millis(100)));
}
