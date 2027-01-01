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

//! The messages and the actors of `AtLeastOnceDeliverySpec.scala:26-199`.

use std::{
  collections::{BTreeMap, BTreeSet},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{
    AtLeastOnceDeliveryConfig, CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext,
    RecoveryEvent, UnconfirmedWarning,
  },
  delivery::{DeliverySnapshot, UnconfirmedDelivery},
  snapshot::protocol::SaveSnapshotSuccess,
};
use serde::{Deserialize, Serialize};

use crate::fixture::TestError;

#[derive(Clone, Debug)]
pub struct Req(pub String);

#[derive(Clone, Debug, PartialEq)]
pub struct ReqAck;

#[derive(Clone, Debug, PartialEq)]
pub struct InvalidReq;

/// `Evt`. A destination is in its serialization format.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub enum Evt {
  AcceptedReq { payload: String, destination: String },
  ReqDone(u64),
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Action {
  pub id: u64,
  pub payload: String,
}

impl Action {
  pub fn new(id: u64, payload: &str) -> Self {
    Self { id, payload: payload.into() }
  }
}

pub struct ActionAck(u64);
pub struct Boom;
pub struct SaveSnap;

/// `Snap(deliverySnapshot)` with its paths in their serialization format.
#[derive(Deserialize, Serialize)]
pub struct Snap {
  current_delivery_id: u64,
  unconfirmed: Vec<(String, Action)>,
}

impl Snap {
  fn new(snapshot: &DeliverySnapshot<ActorPath, Message>) -> Self {
    let unconfirmed = snapshot.unconfirmed_deliveries.iter().map(|delivery| {
      let action = delivery.message.downcast_ref::<Action>().expect("an action").clone();
      assert_eq!(action.id, delivery.delivery_id);
      (delivery.destination.to_serialization_format(), action)
    });
    Self { current_delivery_id: snapshot.current_delivery_id, unconfirmed: unconfirmed.collect() }
  }

  fn delivery_snapshot(&self) -> DeliverySnapshot<ActorPath, Message> {
    let unconfirmed = self
      .unconfirmed
      .iter()
      .map(|(destination, action)| UnconfirmedDelivery {
        delivery_id: action.id,
        destination: path_of(destination),
        message: Message::new(action.clone()),
      })
      .collect();
    DeliverySnapshot {
      current_delivery_id: self.current_delivery_id,
      unconfirmed_deliveries: DropOneByOne(unconfirmed),
    }
  }
}

fn path_of(text: &str) -> ActorPath {
  ActorPath::from_string(text).expect("the path of a destination")
}

/// The parameters of `senderProps`.
#[derive(Clone)]
pub struct Sender {
  pub test_actor: ActorRef,
  pub name: String,
  pub redeliver_interval: Duration,
  pub warn_after_number_of_unconfirmed_attempts: u64,
  pub redelivery_burst_limit: u64,
  pub destinations: BTreeMap<char, ActorPath>,
  pub is_async: bool,
  pub actor_selection_delivery: bool,
}

impl Sender {
  pub fn props(self) -> Props {
    EventsourcedActor::props(move || SenderActor { sender: self.clone(), last_snapshot_asked_for_by: None })
  }
}

struct SenderActor {
  sender: Sender,
  last_snapshot_asked_for_by: Option<ActorRef>,
}

impl SenderActor {
  fn on_req(&mut self, context: &mut CommandContext<'_, '_, Self>, payload: &str) -> Result<(), ActorError> {
    let Some(first) = payload.chars().next() else {
      context.sender().tell(InvalidReq, context.self_ref());
      return Ok(());
    };
    let destination = self.sender.destinations[&first.to_ascii_uppercase()].to_serialization_format();
    let accepted = Message::new(Evt::AcceptedReq { payload: payload.into(), destination });
    let handler = |this: &mut Self, context: &mut CommandContext<'_, '_, Self>, event: Message| {
      this.update_state(context, &event)?;
      context.sender().tell(ReqAck, context.self_ref());
      Ok(())
    };
    if self.sender.is_async {
      context.persist_async(accepted, handler)
    } else {
      context.persist(accepted, handler)
    }
  }

  fn on_ack(&mut self, context: &mut CommandContext<'_, '_, Self>, id: u64) -> Result<(), ActorError> {
    if !context.confirm_delivery(id) {
      return Ok(());
    }
    let done = Message::new(Evt::ReqDone(id));
    let handler =
      |this: &mut Self, context: &mut CommandContext<'_, '_, Self>, event: Message| this.update_state(context, &event);
    if self.sender.is_async {
      context.persist_async(done, handler)
    } else {
      context.persist(done, handler)
    }
  }

  fn update_state(&mut self, context: &mut CommandContext<'_, '_, Self>, event: &Message) -> Result<(), ActorError> {
    match event.downcast_ref::<Evt>().expect("an event of the sender") {
      | Evt::AcceptedReq { payload, destination } if self.sender.actor_selection_delivery => {
        let selection = context.actor_context_mut().actor_selection(&path_of(destination));
        context.deliver_to_selection(&selection, |id| Message::new(Action::new(id, payload)))?;
      },
      | Evt::AcceptedReq { payload, destination } => {
        context.deliver(path_of(destination), |id| Message::new(Action::new(id, payload)))?;
      },
      | Evt::ReqDone(id) => {
        context.confirm_delivery(*id);
      },
    }
    Ok(())
  }

  /// `updateState` during the recovery.
  fn recover_state(&mut self, context: &mut RecoveryContext<'_, '_, Self>, event: &Message) -> Result<(), ActorError> {
    match event.downcast_ref::<Evt>().expect("an event of the sender") {
      | Evt::AcceptedReq { payload, destination } if self.sender.actor_selection_delivery => {
        let selection = context.actor_context().actor_selection(&path_of(destination));
        context.deliver_to_selection(&selection, |id| Message::new(Action::new(id, payload)))?;
      },
      | Evt::AcceptedReq { payload, destination } => {
        context.deliver(path_of(destination), |id| Message::new(Action::new(id, payload)))?;
      },
      | Evt::ReqDone(id) => {
        context.confirm_delivery(*id);
      },
    }
    Ok(())
  }
}

impl PersistentActorBehavior for SenderActor {
  fn persistence_id(&self) -> &str {
    &self.sender.name
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(AtLeastOnceDeliveryConfig {
      redeliver_interval: self.sender.redeliver_interval,
      warn_after_number_of_unconfirmed_attempts: self.sender.warn_after_number_of_unconfirmed_attempts,
      redelivery_burst_limit: self.sender.redelivery_burst_limit,
      ..defaults
    })
  }

  fn receive_recover(
    &mut self,
    context: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(event) => self.recover_state(context, &event.payload),
      | RecoveryEvent::SnapshotOffer(offer) => {
        let snap = offer.snapshot.downcast_ref::<Snap>().expect("the snapshot of the sender");
        context.set_delivery_snapshot(snap.delivery_snapshot());
        Ok(())
      },
      | RecoveryEvent::RecoveryCompleted => Ok(()),
    }
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    if let Some(Req(payload)) = message.downcast_ref() {
      return self.on_req(context, payload);
    }
    if let Some(ActionAck(id)) = message.downcast_ref() {
      return self.on_ack(context, *id);
    }
    if message.is::<Boom>() {
      return Err(TestError("boom".into()).into());
    }
    if message.is::<SaveSnap>() {
      self.last_snapshot_asked_for_by = Some(context.sender());
      let snapshot = context.get_delivery_snapshot().expect("the delivery is enabled");
      context.save_snapshot(Message::new(Snap::new(&snapshot)));
    } else if message.is::<SaveSnapshotSuccess>() {
      if let Some(asked) = &self.last_snapshot_asked_for_by {
        asked.tell(message, context.self_ref());
      }
    } else if message.is::<UnconfirmedWarning>() {
      self.sender.test_actor.tell(message, context.self_ref());
    }
    Ok(())
  }
}

/// `Destination`: reports each action once, and confirms every copy.
struct Destination {
  test_actor: ActorRef,
  all_received: BTreeSet<u64>,
}

pub fn destination_props(test_actor: ActorRef) -> Props {
  Props::new(move || Destination { test_actor: test_actor.clone(), all_received: BTreeSet::new() })
}

impl Actor for Destination {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(Action { id, .. }) = message.downcast_ref() else {
      return Ok(());
    };
    let id = *id;
    if self.all_received.insert(id) {
      self.test_actor.tell(message, context.self_ref());
    }
    context.sender().tell(ActionAck(id), context.self_ref());
    Ok(())
  }
}

/// `Unreliable`: loses every `drop_mod`th message.
struct Unreliable {
  drop_mod: u32,
  target: ActorRef,
  count: u32,
}

pub fn unreliable_props(drop_mod: u32, target: ActorRef) -> Props {
  Props::new(move || Unreliable { drop_mod, target: target.clone(), count: 0 })
}

impl Actor for Unreliable {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.count += 1;
    if !self.count.is_multiple_of(self.drop_mod) {
      self.target.forward(message, context);
    }
    Ok(())
  }
}

/// `DeliverToStarSelection`: answers with the text of the refusal.
pub struct DeliverToStarSelection(pub String);

impl PersistentActorBehavior for DeliverToStarSelection {
  fn persistence_id(&self) -> &str {
    &self.0
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(
    &mut self,
    context: &mut CommandContext<'_, '_, Self>,
    message: Message,
  ) -> Result<(), ActorError> {
    let any = message.downcast_ref::<String>().cloned().unwrap_or_default();
    let selection = context.actor_context_mut().actor_selection_from_string("*");
    if let Err(refusal) = context.deliver_to_selection(&selection, |id| Message::new(format!("{any}{id}"))) {
      context.sender().tell(refusal, context.self_ref());
    }
    Ok(())
  }
}
