// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor that flushes the associations before the transport shuts down (`FlushOnShutdown.scala`).

use alloc::{borrow::ToOwned, collections::BTreeMap, format, vec::Vec};
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    error::IllegalArgumentException,
    logging::{LogLevel, LogPublisher},
    scheduler::Cancellable,
    supervision::ActorError,
    Actor, ActorContext, DiagnosticActorLogging, Props,
  },
  message::Message,
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::flush::OwedAcks;

use super::{FlushCompletion, FlushedAssociation};
use crate::kernel::{control::UniqueAddress, serialization::artery::ActorSystemTerminatingAck};

struct Timeout;

/// Tells every association that this actor system terminates, and waits until the peers have
/// acknowledged it or the timeout has passed.
///
/// The transport starts it as a system actor on the internal dispatcher, and goes on with its
/// shutdown once the [`FlushCompletion`] has an outcome (`ArteryTransport.scala:643-667`).
pub struct FlushOnShutdown {
  done: FlushCompletion,
  timeout: Duration,
  associations: Arc<Vec<Arc<dyn FlushedAssociation>>>,
  remaining: BTreeMap<(Address, u64), OwedAcks>,
  timeout_task: Option<Arc<dyn Cancellable>>,
  log: LogPublisher,
}

impl FlushOnShutdown {
  /// The actor that flushes `associations` within `timeout` and then completes `done`
  /// (`FlushOnShutdown.scala:31-34`).
  ///
  /// # Errors
  ///
  /// [`IllegalArgumentException`] when there is no association to flush.
  pub fn props(
    done: FlushCompletion,
    timeout: Duration,
    associations: Vec<Arc<dyn FlushedAssociation>>,
  ) -> Result<Props, IllegalArgumentException> {
    if associations.is_empty() {
      return Err(IllegalArgumentException::new("requirement failed".to_owned()));
    }
    let associations = Arc::new(associations);
    Ok(Props::diagnostic(move |log| Self {
      done: done.clone(),
      timeout,
      associations: Arc::clone(&associations),
      remaining: BTreeMap::new(),
      timeout_task: None,
      log,
    }))
  }

  fn send_hints(&mut self, context: &ActorContext<'_>) -> Result<(), ActorError> {
    let reply_to = context.self_ref();
    for association in self.associations.iter() {
      let expected = OwedAcks::new(association.send_termination_hint(&reply_to)?);
      if let Some(peer) = association.unique_remote_address() {
        self.remaining.insert(key(&peer), expected);
      }
    }
    Ok(())
  }

  fn on_ack(&mut self, from: &UniqueAddress) {
    let from = key(from);
    // A system that is not in the map owes nothing, and its acknowledgement removes nothing.
    match self.remaining.get(&from).copied().and_then(OwedAcks::after_ack) {
      | Some(left) => self.remaining.insert(from, left),
      | None => self.remaining.remove(&from),
    };
  }

  fn debug(&self, text: &str) {
    self.log.log::<&str>(LogLevel::Debug, text, &[]);
  }
}

fn key(peer: &UniqueAddress) -> (Address, u64) {
  (peer.address().clone(), peer.uid())
}

impl Actor for FlushOnShutdown {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let own = context.self_ref();
    // Pekko's constructor books the timeout (`FlushOnShutdown.scala:49-50`). When the scheduler refuses
    // it, no hint goes out and `done` stays open there, too.
    self.timeout_task = Some(context.scheduler().schedule_once_message(
      self.timeout,
      own.clone(),
      Message::new(Timeout),
      own.clone(),
      context.dispatcher(),
    )?);
    if let Err(error) = self.send_hints(context) {
      self.done.complete(Err(error.clone()));
      return Err(error);
    }
    if self.remaining.values().all(|owed| owed.count() == 0) {
      self.done.complete(Ok(()));
      context.stop(&own);
    }
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(ack) = message.downcast_ref::<ActorSystemTerminatingAck>() {
      self.debug(&format!("ActorSystemTerminatingAck from [{:?}]", ack.from()));
      self.on_ack(ack.from());
      if self.remaining.is_empty() {
        self.debug("Flushing completed");
        context.stop(&context.self_ref());
      }
    } else if message.is::<Timeout>() {
      self.debug(&format!(
        "Flush of remote transport timed out after [{:?}]. Remaining [{}] associations.",
        self.timeout,
        self.remaining.len()
      ));
      context.stop(&context.self_ref());
    } else {
      context.unhandled(message);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(task) = self.timeout_task.take() {
      task.cancel();
    }
    self.done.complete(Ok(()));
    self.debug("FlushOnShutdown stopped");
    Ok(())
  }
}

impl DiagnosticActorLogging for FlushOnShutdown {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}
