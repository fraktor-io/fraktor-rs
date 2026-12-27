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

//! The actor that orders the shutdown of the remote daemon and the transport
//! (`RemoteActorRefProvider.scala:67-108`).

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    fsm::{Fsm, FsmState},
    logging::{LogLevel, LogPublisher},
    supervision::ActorError,
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    Actor, ActorContext, DiagnosticActorLogging, Props, Status,
  },
  message::Message,
  sync::Arc,
  Done,
};
use fraktor_remote_kernel_domain::shutdown::{
  RemotingTerminatorAction, RemotingTerminatorEvent, RemotingTerminatorPhase,
};

use super::RemotingTerminatorInternals;

type Internals = Option<RemotingTerminatorInternals>;

/// Holds the end of the actor system back until remoting has shut down.
///
/// The provider starts it as the system actor `remoting-terminator`, on the dispatcher of
/// remoting, and then sends [`RemotingTerminatorInternals`]
/// (`RemoteActorRefProvider.scala:240-269`). From then on it is a termination hook of the system
/// guardian. When the system terminates, it first has the remote daemon stop its children, then
/// shuts the transport down, and then lets the guardian go on, also when the transport fails.
///
/// It is a state machine as in Pekko. A subscriber hears of its
/// [`RemotingTerminatorPhase`], and an unexpected message is logged as a warning and changes nothing.
pub struct RemotingTerminator {
  system_guardian: ActorRef,
  log: LogPublisher,
  /// Built in `pre_start`, where the actor has its context and its log.
  machine: Option<Fsm<RemotingTerminatorPhase, Internals>>,
}

impl RemotingTerminator {
  /// The actor that registers with `system_guardian` (`RemoteActorRefProvider.scala:241`).
  ///
  /// It names no dispatcher: the provider sets the one of its settings.
  #[must_use]
  pub fn props(system_guardian: ActorRef) -> Props {
    Props::diagnostic(move |log| Self { system_guardian: system_guardian.clone(), log, machine: None })
  }

  fn machine(&self, context: &ActorContext<'_>) -> Fsm<RemotingTerminatorPhase, Internals> {
    let mut machine = Fsm::new(context);
    machine.with_state_display();
    machine.start_with(RemotingTerminatorPhase::Uninitialized, None);
    for phase in [
      RemotingTerminatorPhase::Uninitialized,
      RemotingTerminatorPhase::Idle,
      RemotingTerminatorPhase::WaitDaemonShutdown,
      RemotingTerminatorPhase::WaitTransportShutdown,
    ] {
      let (guardian, log) = (self.system_guardian.clone(), self.log.clone());
      machine.when(phase, move |context, view, message, internals| {
        let (next, action) = view.state_name().transition(event_of(message));
        if perform(action, context, &guardian, &log, message, internals.as_ref()).is_none() {
          return Ok(None);
        }
        Ok(Some(match action {
          | RemotingTerminatorAction::CompleteHook { .. } => FsmState::stop(),
          | RemotingTerminatorAction::RegisterHook => {
            FsmState::goto(next).using(message.downcast_ref::<RemotingTerminatorInternals>().cloned())
          },
          | _ => FsmState::goto(next),
        }))
      });
    }
    machine
  }
}

fn event_of(message: &Message) -> RemotingTerminatorEvent {
  if message.is::<RemotingTerminatorInternals>() {
    RemotingTerminatorEvent::InternalsReceived
  } else if message.is::<TerminationHook>() {
    RemotingTerminatorEvent::TerminationRequested
  } else if message.is::<TerminationHookDone>() {
    RemotingTerminatorEvent::DaemonDone
  } else if message.is::<Done>() {
    RemotingTerminatorEvent::TransportDone
  } else if message.downcast_ref::<Status>().is_some_and(Status::is_failure) {
    RemotingTerminatorEvent::TransportFailed
  } else {
    RemotingTerminatorEvent::Other
  }
}

/// Returns `None` when the state machine is to treat the message as unhandled.
fn perform(
  action: RemotingTerminatorAction,
  context: &mut ActorContext<'_>,
  guardian: &ActorRef,
  log: &LogPublisher,
  message: &Message,
  internals: Option<&RemotingTerminatorInternals>,
) -> Option<()> {
  let info = |text| log.log::<&str>(LogLevel::Info, text, &[]);
  match action {
    | RemotingTerminatorAction::RegisterHook => context.tell(guardian, RegisterTerminationHook),
    | RemotingTerminatorAction::NotifyDaemon => {
      let internals = internals?;
      info("Shutting down remote daemon.");
      context.tell(internals.remote_daemon(), TerminationHook);
    },
    | RemotingTerminatorAction::ShutDownTransport => {
      let internals = internals?;
      info("Remote daemon shut down; proceeding with flushing remote transports.");
      internals.shut_down_transport(context);
    },
    | RemotingTerminatorAction::CompleteHook { failed } => {
      match message.downcast_ref::<Status>().and_then(Status::failure_cause) {
        | Some(cause) if failed => log.error::<_, &str>(Arc::new(cause), "Remoting shut down with error", &[]),
        | _ => info("Remoting shut down."),
      }
      context.tell(guardian, TerminationHookDone);
    },
    | RemotingTerminatorAction::Unhandled => return None,
  }
  Some(())
}

impl Actor for RemotingTerminator {
  /// `RequiresMessageQueue[UnboundedMessageQueueSemantics]` (`RemoteActorRefProvider.scala:70`).
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxSemantics::Unbounded.into())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let mut machine = self.machine(context);
    machine.pre_start(context)?;
    self.machine = Some(machine);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match &mut self.machine {
      | Some(machine) => machine.receive(context, message),
      | None => Ok(()),
    }
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    match &mut self.machine {
      | Some(machine) => machine.post_stop_with_context(context),
      | None => Ok(()),
    }
  }
}

impl DiagnosticActorLogging for RemotingTerminator {
  fn log(&mut self) -> &mut LogPublisher {
    &mut self.log
  }
}
