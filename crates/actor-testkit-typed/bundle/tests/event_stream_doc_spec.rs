// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Apache Pekko v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.scala`.

use std::{convert::Infallible, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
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
