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

//! The actor that starts the workers of an I/O extension and owns their selector.

use alloc::format;
use alloc::string::{String, ToString};

use fraktor_actor_domain::io::{CapacityVerdict, SelectorCapacity};

mod channel_readable;
mod channel_registration;
mod channel_registry;
mod channel_writable;
mod has_failure_message;
mod registration_sink;
mod registration_table;
mod retry;
mod selection_handler_settings;
mod worker_for_command;

pub use channel_readable::ChannelReadable;
pub use channel_registration::ChannelRegistration;
pub use channel_registry::ChannelRegistry;
pub use channel_writable::ChannelWritable;
pub use has_failure_message::HasFailureMessage;
pub use retry::Retry;
pub use selection_handler_settings::SelectionHandlerSettings;
pub use worker_for_command::WorkerForCommand;

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::WeakActorSystem,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    logging::{empty_mdc, ActorLogClass, Debug, LogLevel},
    supervision::{ActorError, Directive, FailureCause, FailureKind, SupervisorStrategy},
    Actor, ActorContext, Props, Terminated,
  },
  executor::{Executor, ACTOR_LOG_CLASS},
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
};

#[cfg(test)]
#[path = "selection_handler_test.rs"]
mod tests;

/// Starts a worker for each command, as long as it has a place for one, and owns their selector.
///
/// Mirrors `org.apache.pekko.io.SelectionHandler`. The actor of an I/O extension sends it a
/// [`WorkerForCommand`]. A handler without a free place gives the command back to its parent, a random
/// pool, as a [`Retry`]. When no retry is left, the commander gets the failure message of the command.
///
/// A worker that ends gives its place back when this actor handles its `Terminated`, as in Pekko. The host
/// may still be closing the channel of that worker then.
pub struct SelectionHandler {
  settings: SelectionHandlerSettings,
  system: WeakActorSystem,
  registry: Option<ChannelRegistry>,
  capacity: SelectorCapacity,
  sequence_number: u64,
}

impl SelectionHandler {
  /// The recipe of one handler.
  #[must_use]
  pub fn props(settings: SelectionHandlerSettings) -> Props {
    Props::with_context(move |context| Self {
      capacity: settings.capacity(),
      settings: settings.clone(),
      system: context.system(),
      registry: None,
      sequence_number: 0,
    })
  }

  /// The recipe of a random pool of `nr_of_selectors` handlers, which run on `dispatcher` like the pool.
  ///
  /// Mirrors `SelectorBasedManager.selectorPool`, whose name is `selectors`.
  #[must_use]
  pub fn pool_props(settings: SelectionHandlerSettings, nr_of_selectors: usize, dispatcher: &str) -> Props {
    let router = RouterConfig::new(PoolKind::Random, nr_of_selectors).with_router_dispatcher(dispatcher);
    Self::props(settings).with_dispatcher(dispatcher).with_router(router)
  }

  /// Mirrors `spawnChildWithCapacityProtection`.
  fn start_worker(
    &mut self,
    context: &mut ActorContext<'_>,
    command: &WorkerForCommand,
    retries_left: u32,
  ) -> Result<(), ActorError> {
    if self.settings.trace_logging() {
      context.log_debug(&format!("Executing [{command:?}]"));
    }
    match self.capacity.admit(retries_left) {
      | CapacityVerdict::Start => {
        let started = self.spawn(context, command);
        if started.is_err() {
          self.capacity.release();
        }
        started
      },
      | CapacityVerdict::Retry(left) => {
        context.log_debug(&format!("Rejecting [{command:?}] with [{retries_left}] retries left, retrying..."));
        let parent = context.parent();
        context.forward(&parent, Message::new(Retry::new(command.clone(), left)));
        Ok(())
      },
      | CapacityVerdict::Refuse => {
        context.log(LogLevel::Warning, || format!("Rejecting [{command:?}] with no retries left, aborting..."));
        command.commander().send_message(command.failure_message(), context.self_ref());
        Ok(())
      },
    }
  }

  fn spawn(&mut self, context: &mut ActorContext<'_>, command: &WorkerForCommand) -> Result<(), ActorError> {
    let Some(registry) = &self.registry else {
      return Err(ActorError::message("the selector is not open"));
    };
    let name = self.sequence_number.to_string();
    self.sequence_number += 1;
    let props = command.child_props(registry).with_dispatcher(self.settings.worker_dispatcher());
    let child = context.actor_of(props, &name).map_err(ActorError::from)?;
    if self.capacity.is_limited() {
      context.watch(&child).map_err(ActorError::from)?;
    }
    Ok(())
  }

  /// Publishes the failure of a worker at the debug level, as the `logFailure` of Pekko's handler does for
  /// every directive.
  fn log_failure(system: &WeakActorSystem, child: &ActorRef, cause: &FailureCause) {
    let wrapped = cause.cause().filter(|_| cause.kind() == FailureKind::Initialization);
    let text = match wrapped {
      | Some(inner) => {
        inner.message().map(String::from).or_else(|| inner.cause_type().map(|name| simple_name(name).to_string()))
      },
      | None => cause.message().map(String::from),
    };
    let path = child.path().to_string();
    let event = match &text {
      | Some(text) => Debug::new(path, ACTOR_LOG_CLASS, text),
      | None => Debug::new(path, ACTOR_LOG_CLASS, "").without_message(),
    };
    let event = event.with_diagnostics(empty_mdc(), Some(ActorLogClass::of::<Self>()));
    system.if_present(|system| Executor::lend(&system.upgrade(), |executor| executor.publish_as_cell(event)));
  }
}

/// The last part of the path of a type, as `Logging.simpleName` takes that of a class.
fn simple_name(type_name: &str) -> &str {
  type_name.rsplit("::").next().unwrap_or(type_name)
}

impl Actor for SelectionHandler {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::Semantics(MailboxSemantics::Unbounded))
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let system = context.system();
    system.register_dead_letter_suppression::<ChannelReadable>();
    system.register_dead_letter_suppression::<ChannelWritable>();
    self.registry = Some(self.settings.open_registry().map_err(ActorError::from)?);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<WorkerForCommand>() {
      let retries = self.settings.association_retries();
      self.start_worker(context, command, retries)
    } else if let Some(retry) = message.downcast_ref::<Retry>() {
      self.start_worker(context, retry.command(), retry.retries_left())
    } else if message.is::<Terminated>() {
      // Only workers are watched, so every notice is about one of them.
      self.capacity.release();
      Ok(())
    } else {
      context.unhandled(message);
      Ok(())
    }
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(registry) = self.registry.take() {
      registry.shutdown();
    }
    Ok(())
  }

  /// A worker never recovers from a failure, so it stops.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let system = self.system.clone();
    SupervisorStrategy::stopping_strategy().with_logging_enabled(false).with_decider(move |child, cause| {
      Self::log_failure(&system, child, cause);
      match cause.kind() {
        | FailureKind::NonException => Directive::Escalate,
        | _ => Directive::Stop,
      }
    })
  }
}
