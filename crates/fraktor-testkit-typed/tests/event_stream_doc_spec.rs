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
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.scala`.

use std::{convert::Infallible, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed::{
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  eventstream::{AllDeadLetters, DeadLetter, EventStream},
};

enum DeadLetterCommand {
  DeadLetterWrapper(DeadLetter),
}

fn dead_letter_listener() -> Behavior<DeadLetterCommand> {
  Behaviors::setup(|context: &mut dyn ActorContext<DeadLetterCommand>| {
    let adapter = context.message_adapter(DeadLetterCommand::DeadLetterWrapper);
    context.system().event_stream().tell(EventStream::subscribe(adapter));

    Behaviors::receive(|context: &mut dyn ActorContext<DeadLetterCommand>, command: DeadLetterCommand| {
      let DeadLetterCommand::DeadLetterWrapper(letter) = command;
      let message = letter.with_message::<String, _>(Clone::clone).unwrap_or_default();
      context.log().info(&format!(
        "Dead letter received from sender ({}) to recipient ({}) with message: {message}",
        letter.sender().path().name(),
        letter.recipient().path().name(),
      ));
      Behaviors::same()
    })
  })
}

enum AllDeadLetterCommand {
  AllDeadLettersWrapper(AllDeadLetters),
}

fn all_dead_letter_listener() -> Behavior<AllDeadLetterCommand> {
  Behaviors::setup(|context: &mut dyn ActorContext<AllDeadLetterCommand>| {
    let adapter = context.message_adapter(AllDeadLetterCommand::AllDeadLettersWrapper);
    context.system().event_stream().tell(EventStream::subscribe(adapter));

    Behaviors::receive(|context: &mut dyn ActorContext<AllDeadLetterCommand>, command: AllDeadLetterCommand| {
      let AllDeadLetterCommand::AllDeadLettersWrapper(all_dead_letters) = command;
      match all_dead_letters {
        | AllDeadLetters::DeadLetter(letter) => {
          let message = letter.with_message::<String, _>(Clone::clone).unwrap_or_default();
          context.log().info(&format!(
            "DeadLetter received from sender ({}) to recipient ({}) with message: {message}",
            letter.sender().path().name(),
            letter.recipient().path().name(),
          ));
        },
        | AllDeadLetters::Dropped(dropped) => {
          let sender = dropped.sender().map_or_else(|| String::from("noSender"), |s| s.path().name().to_owned());
          let message = dropped.with_message::<String, _>(Clone::clone).unwrap_or_default();
          context.log().info(&format!(
            "Dropped: sender ({sender}) to recipient ({}) with message: {message}, reason: {}",
            dropped.recipient().path().name(),
            dropped.reason()
          ));
        },
        | AllDeadLetters::SuppressedDeadLetter(suppressed) => {
          let message = suppressed.with_message::<String, _>(Clone::clone).unwrap_or_default();
          context.log().trace(&format!(
            "SuppressedDeadLetter received from sender ({}) to recipient ({}) with message: {message}",
            suppressed.sender().path().name(),
            suppressed.recipient().path().name(),
          ));
        },
        | AllDeadLetters::UnhandledMessage(unhandled) => {
          let message = unhandled.with_message::<String, _>(Clone::clone).unwrap_or_default();
          context.log().info(&format!(
            "UnhandledMessage received from sender ({}) to recipient ({}) with message: {message}",
            unhandled.sender().path().name(),
            unhandled.recipient().path().name(),
          ));
        },
      }
      Behaviors::same()
    })
  })
}

#[test]
fn listen_to_dead_letters() {
  let mut system = ActorSystem::new(
    Behaviors::setup(|context: &mut dyn ActorContext<Infallible>| {
      context.spawn(dead_letter_listener(), "DeadLetterListener");
      Behaviors::empty()
    }),
    "DeadLetterListenerSystem",
    Arc::new(ChannelBoundary::new()),
  );
  system.run_until_idle();
  system.dead_letters::<String>().tell(String::from("undelivered"));
  system.run_until_idle();
  system.close().expect("DeadLetterListenerSystem should close");
}

#[test]
fn listen_to_all_dead_letters() {
  let mut system = ActorSystem::new(
    Behaviors::setup(|context: &mut dyn ActorContext<Infallible>| {
      context.spawn(all_dead_letter_listener(), "AllDeadLetterListener");
      Behaviors::empty()
    }),
    "AllDeadLetterListenerSystem",
    Arc::new(ChannelBoundary::new()),
  );
  system.run_until_idle();
  system.dead_letters::<String>().tell(String::from("undelivered"));
  system.run_until_idle();
  system.close().expect("AllDeadLetterListenerSystem should close");
}
