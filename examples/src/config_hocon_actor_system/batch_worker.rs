// SPDX-License-Identifier: Apache-2.0

//! A worker that reports its start and every job it handles.

use std::sync::mpsc::Sender;

use fraktor_actor_kernel::kernel::{
  actor::{logging::LogPublisher, supervision::ActorError, Actor, ActorContext, DiagnosticActorLogging},
  message::Message,
};

/// Handles numbered jobs and reports each as its name followed by the number.
pub struct BatchWorker {
  log: LogPublisher,
  name: &'static str,
  started: Sender<bool>,
  handled: Sender<String>,
}

impl BatchWorker {
  /// Creates a worker around the log that `Props::diagnostic` hands over. The worker tells `started` whether its log accepts INFO events, and `handled` its jobs.
  #[must_use]
  pub const fn new(log: LogPublisher, name: &'static str, started: Sender<bool>, handled: Sender<String>) -> Self {
    Self { log, name, started, handled }
  }
}

impl Actor for BatchWorker {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.started.send(self.log.is_info_enabled()).map_err(|err| ActorError::message(err.to_string()))
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(job) = message.downcast_ref::<u32>() else {
      ctx.unhandled(message);
      return Ok(());
    };
    self.handled.send(format!("{}{job}", self.name)).map_err(|err| ActorError::message(err.to_string()))
  }
}

impl DiagnosticActorLogging for BatchWorker {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}
