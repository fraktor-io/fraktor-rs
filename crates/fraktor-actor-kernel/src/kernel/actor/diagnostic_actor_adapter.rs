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

//! The actor that applies `DiagnosticActorLogging` around another one.

use alloc::string::ToString;
#[cfg(feature = "test-support")]
use core::any::Any;

use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::supervision::{ActorError, FailureCause, SupervisorStrategy};
use crate::kernel::actor::{
  dispatch_settings::MailboxRequirement, Actor, ActorContext, BeforeInstallToken, DeliveryToken, DiagnosticActorLogging,
};
use crate::kernel::message::Message;

/// Runs `A` and installs its diagnostic context around each delivery.
///
/// Mirrors what mixing `DiagnosticActorLogging` into an actor class does to
/// `aroundReceive`. Every lifecycle hook goes to `A` unchanged. The log the
/// factory received is bound to the system's event stream and the actor's path
/// when the instance starts, before `pre_start` or, on a restart, before
/// `post_restart`, since the recipe builds the instance before it has a
/// context.
#[cfg(feature = "test-support")]
use alloc::boxed::Box;
pub(crate) struct DiagnosticActorAdapter<A> {
  actor: A,
}

impl<A: DiagnosticActorLogging + 'static> DiagnosticActorAdapter<A> {
  /// Wraps `actor`, whose log is still unbound.
  pub(crate) fn new(actor: A) -> Self {
    Self { actor }
  }

  fn bind_log(&mut self, context: &ActorContext<'_>) {
    let source = context.self_ref().path().to_string();
    let stream = context.event_stream();
    self.actor.log().bind_to_actor(stream.as_ref(), &source, ActorLogClass::of::<A>());
  }
}

impl<A: DiagnosticActorLogging + 'static> Actor for DiagnosticActorAdapter<A> {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    A::mailbox_requirement()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.actor.receive(context, message)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.bind_log(context);
    self.actor.pre_start(context)
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.actor.post_stop()
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.actor.post_stop_with_context(context)
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.actor.pre_restart(context, reason, message)
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.actor.post_restart(context, reason)
  }

  #[allow(private_interfaces)]
  fn initialize_before_install(
    &mut self,
    context: &mut ActorContext<'_>,
    token: BeforeInstallToken,
  ) -> Result<(), ActorError> {
    self.bind_log(context);
    self.actor.initialize_before_install(context, token)
  }

  #[allow(private_interfaces)]
  fn enter_delivery(
    &mut self,
    context: &mut ActorContext<'_>,
    message: &Message,
    token: DeliveryToken,
  ) -> Result<(), ActorError> {
    self.actor.enter_delivery(context, message, token)?;
    let mdc = self.actor.mdc(message);
    self.actor.log().set_mdc(Some(&mdc));
    if let Some(shared) = self.actor.log().actor_mdc() {
      context.set_delivery_mdc(shared);
    }
    Ok(())
  }

  #[allow(private_interfaces)]
  fn leave_delivery(&mut self, token: DeliveryToken) {
    self.actor.log().clear_mdc();
    self.actor.leave_delivery(token);
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.actor.supervisor_strategy()
  }

  #[cfg(feature = "test-support")]
  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    self.actor.underlying_snapshot()
  }
}
