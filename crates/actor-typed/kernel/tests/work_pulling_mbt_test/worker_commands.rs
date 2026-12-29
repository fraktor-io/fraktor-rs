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

//! The requests and confirmations of a worker. Only a consumer controller can make them, so each
//! one comes from a real consumer controller that got the messages before it.

use std::{cell::RefCell, collections::BTreeMap, result::Result as StdResult, time::Duration};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  delivery::{
    durable_producer_queue::{Command, State, StoreMessageSentAck},
    Confirmed, ConsumerController, ConsumerControllerSettings, Delivery, ProducerController,
    ProducerControllerSettings, RequestNext,
  },
};

use crate::host::{drain, field, text, Shared, Stage};

type Producer = ProducerController<String>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Answer {
  /// Everything up to `confirmed` has arrived, and the messages up to `through` may come.
  Request {
    confirmed: u64,
    through: u64,
  },
  Ack(u64),
}

/// `answer` in the form that a producer controller takes.
pub(crate) fn command(answer: Answer) -> Producer {
  thread_local!(static MADE: RefCell<BTreeMap<Answer, Producer>> = const { RefCell::new(BTreeMap::new()) });
  let made = MADE.with_borrow(|made| made.get(&answer).cloned());
  made.unwrap_or_else(|| {
    let command = make(answer);
    MADE.with_borrow_mut(|made| made.insert(answer, command.clone()));
    command
  })
}

/// The first request after the message `first` goes up to `first - 1 + window`
/// (`ConsumerControllerImpl.scala:379, 567`). It confirms nothing while `first` lacks a chunk.
fn make(answer: Answer) -> Producer {
  let commands = match answer {
    | Answer::Ack(seq_nr) => commands_after(seq_nr, "a", 1),
    | Answer::Request { confirmed: 0, through } => commands_after(through, "ab", 1),
    | Answer::Request { confirmed, through } => commands_after(confirmed, "a", through - confirmed + 1),
  };
  let command = commands.iter().find(|command| read(&text(command)) == Some(answer)).cloned();
  command.unwrap_or_else(|| panic!("no {answer:?} in {commands:?}"))
}

fn read(command: &str) -> Option<Answer> {
  let number = |name| field(command, name).parse().expect("a number");
  if command.contains("Ack {") {
    return Some(Answer::Ack(number("seq_nr: ")));
  }
  (command.contains("Request {") && command.contains("via_timeout: false"))
    .then(|| Answer::Request { confirmed: number("confirmed: "), through: number("through: ") })
}

/// Keeps what a producer controller gets.
#[derive(Clone, Default)]
struct Kept(Shared<Vec<Producer>>);

impl BehaviorInterceptor<Producer> for Kept {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Producer>,
    message: Producer,
    target: &ReceiveTarget<'_, Producer>,
  ) -> StdResult<PartialReceive<Producer>, ActorError> {
    self.0.lock().expect("commands").push(message.clone());
    target.apply(ctx, message)
  }
}

/// What a consumer controller sends that gets a message with the sequence number `first`, confirms
/// it and stops. A message with two characters has two chunks, and the second one does not come.
fn commands_after(first: u64, message: &str, window: u64) -> Vec<Producer> {
  let mut stage = Stage::new("worker");
  let queue = Behaviors::receive_message(move |command: Command<String>| {
    match command {
      | Command::LoadState { reply_to } => {
        reply_to.tell(State { current_seq_nr: first, highest_confirmed_seq_nr: first - 1, ..State::empty() });
      },
      | Command::StoreMessageSent { sent, reply_to } if sent.seq_nr == first => {
        reply_to.tell(StoreMessageSentAck { stored_seq_nr: first });
      },
      | Command::StoreMessageSent { .. } | Command::StoreMessageConfirmed { .. } => {},
    }
    Behaviors::same()
  });
  let kept = Kept::default();
  let interceptor = kept.clone();
  let settings = ProducerControllerSettings {
    chunk_large_messages_bytes: 1,
    resend_first_interval: Duration::from_secs(1_000_000),
    ..Default::default()
  };
  let producer_controller = stage.spawn(Behaviors::intercept(
    move || interceptor.clone(),
    ProducerController::with_durable_queue("p", queue, settings),
  ));
  let (producer, requests) = stage.inbox::<RequestNext<String>>();
  let (consumer, deliveries) = stage.inbox::<Delivery<String>>();
  let flow_control_window = u32::try_from(window).expect("a small window");
  let settings = ConsumerControllerSettings { flow_control_window, ..Default::default() };
  let consumer_controller = stage.spawn(ConsumerController::with_settings(settings));
  producer_controller.tell(ProducerController::start(producer));
  consumer_controller.tell(ConsumerController::start(consumer));
  consumer_controller.tell(ConsumerController::register_to_producer_controller(producer_controller));
  stage.settle();
  for request in drain(&requests) {
    request.send_next_to.tell(message.to_owned());
  }
  stage.settle();
  for delivery in drain(&deliveries) {
    delivery.confirm_to.tell(Confirmed);
  }
  stage.settle();
  // A consumer controller that stops repeats its last confirmation.
  stage.run(move |ctx| ctx.stop(&consumer_controller));
  drain(&kept.0)
}
