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

//! Shared actors and protocols for the typed `EventStream` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/eventstream/EventStreamDocSpec.
//! scala` (`#listen-to-dead-letters`, `#listen-to-super-class`).

mod all_dead_letter_event;
mod dead_letter_listener_command;
mod demo_message;
mod event_bridge;

pub use all_dead_letter_event::AllDeadLetterEvent;
pub use dead_letter_listener_command::DeadLetterListenerCommand;
pub use demo_message::DemoMessage;
use event_bridge::EventBridge;
use fraktor_actor_kernel::kernel::{
  actor::dead_letter::{AllDeadLetters, AnyDeadLetter, DeadLetter as ClassicDeadLetter},
  event::EventClass,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors},
  eventstream::{DeadLetter, Dropped, UnhandledMessage},
};

/// Subscribes to [`DeadLetter`] events on the system `EventStream`, unwraps typed
/// [`DemoMessage`] payloads via [`DeadLetter::with_message`], logs them, and reports
/// formatted summaries to `observer`.
#[must_use]
pub fn dead_letter_listener(observer: ActorRef<String>, ready: ActorRef<()>) -> Behavior<DeadLetterListenerCommand> {
  Behaviors::setup(move |ctx| {
    let self_ref = ctx.self_ref();
    let bridge_props = EventBridge::props(self_ref, |message| {
      message
        .downcast_ref::<ClassicDeadLetter>()
        .map(|dead| DeadLetterListenerCommand::DeadLetterWrapper(DeadLetter::from_classic(dead.clone())))
    });
    if let Some(bridge) = ctx.actor_of(bridge_props) {
      let subscribed = ctx
        .to_classic(|classic| {
          classic
            .event_stream()
            .is_some_and(|stream| stream.subscribe(Some(bridge), EventClass::of::<ClassicDeadLetter>()))
        })
        .unwrap_or(false);
      if subscribed {
        ready.tell(());
      }
    }

    let observer = observer.clone();
    Behaviors::receive(move |ctx, command| match command {
      | DeadLetterListenerCommand::DeadLetterWrapper(dead_letter) => {
        if let Some(text) = dead_letter.with_message::<DemoMessage, _>(|msg| msg.text().to_owned()) {
          let recipient_path = dead_letter.recipient().path();
          let recipient = recipient_path.name();
          let line = format!("DeadLetter to ({recipient}) with message: {text}");
          ctx.log().info(&line);
          observer.tell(line);
        }
        Behaviors::same()
      },
    })
  })
}

/// Subscribes to the [`AllDeadLetters`] superclass channel on the system `EventStream`
/// (`DeadLetter`, `Dropped`, `SuppressedDeadLetter`, and `UnhandledMessage`), logs each
/// matching event, and reports formatted summaries to `observer`.
#[must_use]
pub fn all_dead_letter_listener(observer: ActorRef<String>, ready: ActorRef<()>) -> Behavior<AllDeadLetterEvent> {
  Behaviors::setup(move |ctx| {
    let self_ref = ctx.self_ref();
    let bridge_props = EventBridge::props(self_ref, |message| match AnyDeadLetter::from_message(message)? {
      | AnyDeadLetter::DeadLetter(dead) => Some(AllDeadLetterEvent::DeadLetter(DeadLetter::from_classic(dead.clone()))),
      | AnyDeadLetter::Dropped(dropped) => Some(AllDeadLetterEvent::Dropped(Dropped::from_classic(dropped.clone()))),
      | AnyDeadLetter::Suppressed(suppressed) => Some(AllDeadLetterEvent::SuppressedDeadLetter(suppressed.clone())),
      | AnyDeadLetter::Unhandled(unhandled) => {
        Some(AllDeadLetterEvent::UnhandledMessage(UnhandledMessage::from_classic(unhandled.clone())))
      },
    });
    if let Some(bridge) = ctx.actor_of(bridge_props) {
      let subscribed = ctx
        .to_classic(|classic| {
          classic
            .event_stream()
            .is_some_and(|stream| stream.subscribe(Some(bridge), EventClass::of::<AllDeadLetters>()))
        })
        .unwrap_or(false);
      if subscribed {
        ready.tell(());
      }
    }

    let observer = observer.clone();
    Behaviors::receive(move |ctx, event| {
      match event {
        | AllDeadLetterEvent::DeadLetter(dead_letter) => {
          if let Some(text) = dead_letter.with_message::<DemoMessage, _>(|msg| msg.text().to_owned()) {
            let recipient_path = dead_letter.recipient().path();
            let recipient = recipient_path.name();
            let line = format!("AllDeadLetters::DeadLetter to ({recipient}) message={text}");
            ctx.log().info(&line);
            observer.tell(line);
          }
        },
        | AllDeadLetterEvent::Dropped(dropped) => {
          if let Some(text) = dropped.with_message::<DemoMessage, _>(|msg| msg.text().to_owned()) {
            let recipient_path = dropped.recipient().path();
            let recipient = recipient_path.name();
            let reason = dropped.reason();
            let line = format!("AllDeadLetters::Dropped to ({recipient}) message={text} reason={reason}");
            ctx.log().info(&line);
            observer.tell(line);
          }
        },
        | AllDeadLetterEvent::SuppressedDeadLetter(suppressed) => {
          if let Some(msg) = suppressed.message().downcast_ref::<DemoMessage>() {
            let recipient_path = suppressed.recipient().path();
            let recipient = recipient_path.name();
            let line = format!("AllDeadLetters::SuppressedDeadLetter to ({recipient}) message={}", msg.text());
            ctx.log().trace(&line);
            observer.tell(line);
          }
        },
        | AllDeadLetterEvent::UnhandledMessage(unhandled) => {
          let recipient_path = unhandled.recipient().path();
          let recipient = recipient_path.name();
          if recipient == "unhandled-worker" {
            let payload = unhandled
              .with_message::<DemoMessage, _>(|msg| msg.text().to_owned())
              .unwrap_or_else(|| String::from("<moved>"));
            let line = format!("AllDeadLetters::UnhandledMessage to ({recipient}) message={payload}");
            ctx.log().info(&line);
            observer.tell(line);
          }
        },
      }
      Behaviors::same()
    })
  })
}

/// Typed actor that leaves every [`DemoMessage`] unhandled so the kernel publishes
/// an `UnhandledMessage` event on the system `EventStream`.
#[must_use]
pub fn unhandled_worker() -> Behavior<DemoMessage> {
  Behaviors::receive_message(|_| Behaviors::unhandled())
}
