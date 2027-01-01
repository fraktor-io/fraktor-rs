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

//! How each line of [`Line`] comes about. Every scene opens the notes right before the kernel writes its line.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::future::{pending, ready, Ready};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::coordinated_shutdown::{
      settings::CoordinatedShutdownConfig, CoordinatedShutdownId, ShutdownPhaseConfig, UnknownReason,
    },
    fsm::{Fsm, FsmState, FsmStopReason, FsmView},
    logging::{LogClass, LogLevel, LogPublisher, LoggingReceive},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Kill, Props, Receive,
  },
  dispatch::DEFAULT_DISPATCHER_ID,
  io::{
    manager_ref,
    tcp::{protocol::Bind as TcpBind, protocol::TcpCommand, TcpExtensionId, TcpSettings},
    udp::{protocol::Bind as UdpBind, protocol::UdpCommand, UdpExtensionId, UdpSettings, UdpSettingsConfig},
  },
  message::Message,
};
use fraktor_actor_port::io::{
  errors::{IoError, IoErrorKind, IoPhase},
  IoEvent,
};
use fraktor_testkit::test_actor_ref::TestActorRef;

use super::log_lines::{Expected, Line, Recorder, Source, World, SYSTEM};
use super::{TcpNet, UdpNet};

/// The phase before the one that the lines tell of.
const FIRST: &str = "first";
const PHASE: &str = "a";
const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(20);

/// Has the kernel write `line` once. Returns the level and the text that Pekko gives the line.
pub fn write_line(world: &mut World, line: Line, loggers_stopped: bool) -> Expected {
  let writes_later = matches!(line, Line::ShutdownRuns | Line::Configuration | Line::UserLogged);
  assert!(writes_later || !loggers_stopped, "{line:?} is not written once the system has ended");
  match line {
    | Line::FsmUnhandled
    | Line::FsmFailed
    | Line::FsmProcessing
    | Line::FsmTimerSet
    | Line::FsmTimerCancelled
    | Line::FsmTransition => fsm_line(world, line),
    | Line::SelectorRefusal | Line::TcpBindFailed | Line::TcpBound | Line::TcpNoPlace | Line::TcpAcceptFailed => {
      tcp_line(world, line)
    },
    | Line::UdpBindFailed | Line::UdpBound => udp_line(world, line),
    | Line::TimerRemoved | Line::TimerOfOldInstance | Line::TimerOfOldGeneration => timer_line(world, line),
    | Line::ShutdownRuns
    | Line::ShutdownPhaseDisabled
    | Line::ShutdownTaskFailed
    | Line::ShutdownTaskThrew
    | Line::ShutdownPhaseTimedOut => shutdown_line(world, line, loggers_stopped),
    | Line::Configuration | Line::UserLogged => system_line(world, line, loggers_stopped),
    | Line::UnknownSupervisor => test_actor_line(world),
    | Line::PathResolved => resolved_line(world),
    | Line::GuardianFailed | Line::RootFailed => guardian_line(world, line),
    | Line::CellFailed | Line::ReceiveLogged | Line::DeadLetterLogged => cell_line(world, line),
    | Line::DispatcherFailed => dispatcher_line(world),
  }
}

fn expected(level: LogLevel, text: &'static str) -> Expected {
  Expected { level, text, neighbour: None }
}

fn path(elements: &str) -> String {
  format!("fraktor://{SYSTEM}{elements}")
}

fn word(message: &Message) -> Option<&'static str> {
  message.downcast_ref::<&'static str>().copied()
}

/// A `LoggingFSM` with two states. It takes its notes where the line of `line` is written.
fn machine(context: &mut ActorContext<'_>, line: Line, recorder: &Arc<Recorder>) -> Fsm<i32, i32> {
  let mut fsm: Fsm<i32, i32> = Fsm::new(context);
  fsm.enable_logging_fsm();
  fsm.with_state_display();
  fsm.with_data_display();
  fsm.start_with(1, 7);
  let notes = Arc::clone(recorder);
  fsm.when(1, move |_context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &i32| {
    let set_timer = || view.start_single_timer("tick", Message::new("tick"), LONG);
    notes.close();
    match (line, word(event)) {
      | (Line::FsmProcessing, Some("go")) => Ok(Some(FsmState::stay())),
      | (Line::FsmFailed, Some("go")) => {
        notes.open();
        Ok(Some(FsmState::stop_with_reason(FsmStopReason::failure("broken"))))
      },
      | (Line::FsmTimerSet, Some("go")) => {
        notes.open();
        set_timer()?;
        notes.close();
        Ok(Some(FsmState::stay()))
      },
      | (Line::FsmTimerCancelled, Some("go")) => {
        set_timer()?;
        notes.open();
        view.cancel_timer("tick");
        notes.close();
        Ok(Some(FsmState::stay()))
      },
      | (Line::FsmTransition, Some("go")) => {
        notes.open();
        Ok(Some(FsmState::goto(2)))
      },
      | _ => {
        notes.open();
        Ok(None)
      },
    }
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| Ok(None));
  fsm
}

fn fsm_line(world: &mut World, line: Line) -> Expected {
  let recorder = Arc::clone(&world.recorder);
  let fsm = world.system.actor_of(Props::with_context(move |context| machine(context, line, &recorder)));
  world.system.run_until_idle();
  if line == Line::FsmProcessing {
    world.recorder.open();
  }
  fsm.tell("go", world.system.dead_letters());
  world.system.run_until_idle();
  let (level, text) = match line {
    | Line::FsmUnhandled => (LogLevel::Warning, "unhandled event go in state 1"),
    | Line::FsmFailed => (LogLevel::Error, "broken"),
    | Line::FsmProcessing => (LogLevel::Debug, "processing Event(go,7) from "),
    | Line::FsmTimerSet => (LogLevel::Debug, "setting timer 'tick'/1 minute: tick"),
    | Line::FsmTimerCancelled => (LogLevel::Debug, "canceling timer 'tick'"),
    | _ => (LogLevel::Debug, "transition 1 -> 2"),
  };
  expected(level, text)
}

/// Notes nothing of what it hears.
struct Deaf;

impl Actor for Deaf {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn address(port: u16) -> SocketAddr {
  (Ipv4Addr::LOCALHOST, port).into()
}

fn tcp_line(world: &mut World, line: Line) -> Expected {
  // A listener takes the one place.
  let places = if line == Line::TcpAcceptFailed { 2 } else { 1 };
  let settings = TcpSettings::new().with_max_channels(NonZeroU32::new(places)).with_selector_association_retries(0);
  let net = TcpNet::default();
  net.state().is_running = true;
  let io = manager_ref(&TcpExtensionId::new(settings, Box::new(net.clone())), &mut world.system).expect("it starts");
  let user = world.system.actor_of(Props::new(|| Deaf));
  world.system.run_until_idle();
  let bind = |port| io.tell(TcpCommand::Bind(TcpBind::new(user.clone(), address(port))), user.clone());
  if matches!(line, Line::TcpBindFailed | Line::TcpBound) {
    world.recorder.open();
    net.state().refusal = (line == Line::TcpBindFailed).then(|| IoError::new(IoErrorKind::AddressInUse, IoPhase::Bind));
    bind(1);
    world.system.run_until_idle();
    return match line {
      | Line::TcpBindFailed => expected(LogLevel::Error, "Bind failed for TCP channel on endpoint ["),
      | _ => expected(LogLevel::Debug, "Successfully bound to "),
    };
  }
  bind(1);
  world.system.run_until_idle();
  world.recorder.open();
  let key = net.state().sockets[0].key;
  match line {
    | Line::SelectorRefusal => bind(2),
    | Line::TcpNoPlace => {
      let endpoint = net.state().wire();
      net.arrive(key, endpoint, address(3));
    },
    | _ => {
      let op = net.state().sockets[0].accept.take().expect("the listener accepts");
      net.post([IoEvent::AcceptFailed { key, op, error: IoError::new(IoErrorKind::Other, IoPhase::Accept) }]);
    },
  }
  world.system.run_until_idle();
  match line {
    | Line::SelectorRefusal => expected(LogLevel::Warning, "Rejecting ["),
    | Line::TcpNoPlace => Expected {
      neighbour: Some(Source::TcpSelector.text()),
      ..expected(LogLevel::Warning, "Could not register incoming connection since selector capacity limit")
    },
    | _ => expected(LogLevel::Error, "Accept error: could not accept new connection"),
  }
}

fn udp_line(world: &mut World, line: Line) -> Expected {
  let settings = UdpSettings::try_from(UdpSettingsConfig::default()).expect("the default settings are valid");
  let net = UdpNet::default();
  net.state().is_running = true;
  let id = UdpExtensionId::new(settings, Box::new(net.clone()));
  let io = manager_ref(&id, &mut world.system).expect("it starts");
  let user = world.system.actor_of(Props::new(|| Deaf));
  world.system.run_until_idle();
  net.state().refusal = (line == Line::UdpBindFailed).then(|| IoError::new(IoErrorKind::AddressInUse, IoPhase::Bind));
  world.recorder.open();
  io.tell(UdpCommand::Bind(UdpBind::new(user.clone(), address(1))), user);
  world.system.run_until_idle();
  match line {
    | Line::UdpBindFailed => expected(LogLevel::Error, "Failed to bind UDP channel to endpoint ["),
    | _ => expected(LogLevel::Debug, "Successfully bound to ["),
  }
}

/// Has a tick of its timer in the mailbox when it cancels the timer, starts it again, or fails.
struct Ticking(Line);

impl Actor for Ticking {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match (word(&message), self.0) {
      | (Some("arm"), _) => context.timers().start_single_timer("tick", Message::new("tick"), SHORT)?,
      | (Some("act"), Line::TimerRemoved) => context.timers().cancel("tick"),
      | (Some("act"), Line::TimerOfOldGeneration) => {
        context.timers().start_single_timer("tick", Message::new("tick"), LONG)?;
      },
      | (Some("act"), _) => return Err(ActorError::message("boom")),
      | _ => {},
    }
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _: &FailureCause) -> Result<(), ActorError> {
    context.timers().start_single_timer("tick", Message::new("tick"), LONG)?;
    Ok(())
  }
}

fn timer_line(world: &mut World, line: Line) -> Expected {
  let actor = world.system.actor_of(Props::new(move || Ticking(line)));
  actor.tell("arm", world.system.dead_letters());
  world.system.run_until_idle();
  world.recorder.open();
  // The tick comes behind this message, which the actor has not handled when the clock moves.
  actor.tell("act", world.system.dead_letters());
  world.pass(SHORT * 2);
  let text = match line {
    | Line::TimerRemoved => "Received timer [tick] that has been removed, discarding",
    | Line::TimerOfOldInstance => "Received timer [tick] from old restarted instance, discarding",
    | _ => "Received timer [tick] from old generation [1], expected generation [2], discarding",
  };
  expected(LogLevel::Debug, text)
}

/// Two phases, which the end of the system does not run.
pub fn shutdown_settings(line: Line) -> CoordinatedShutdownConfig {
  let phase = |depends_on: BTreeSet<String>, is_enabled| ShutdownPhaseConfig {
    depends_on,
    timeout: Some(SHORT),
    recover: Some(true),
    enabled: Some(is_enabled),
  };
  let first = phase(BTreeSet::new(), true);
  let second = phase(BTreeSet::from([FIRST.to_string()]), line != Line::ShutdownPhaseDisabled);
  CoordinatedShutdownConfig {
    phases: BTreeMap::from([(FIRST.to_string(), first), (PHASE.to_string(), second)]),
    terminate_actor_system: false,
    run_by_actor_system_terminate: false,
    ..CoordinatedShutdownConfig::default()
  }
}

fn shutdown_line(world: &mut World, line: Line, loggers_stopped: bool) -> Expected {
  type Ended = Result<(), Box<dyn StdError + Send + Sync>>;
  let shutdown = world.system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  match line {
    | Line::ShutdownPhaseDisabled => shutdown.add_task(PHASE, "task", || ready(Ended::Ok(()))),
    | Line::ShutdownTaskFailed => shutdown.add_task(PHASE, "task", || ready(Ended::Err("boom".into()))),
    | Line::ShutdownTaskThrew => shutdown.add_task(PHASE, "task", || -> Ready<Ended> { panic!("boom") }),
    | Line::ShutdownPhaseTimedOut => shutdown.add_task(PHASE, "task", pending::<Ended>),
    | _ => Ok(()),
  }
  .expect("the phase is known");
  if loggers_stopped {
    world.end();
  }
  if line == Line::ShutdownRuns {
    world.recorder.open();
  }
  // The task of the first phase runs between the line of the run and the line of the second phase.
  let notes = Arc::clone(&world.recorder);
  let between = move || {
    if line != Line::ShutdownRuns {
      notes.open();
    } else {
      notes.close();
    }
    ready(Ended::Ok(()))
  };
  shutdown.add_task(FIRST, "between", between).expect("the phase is known");
  let ended = shutdown.run(UnknownReason);
  world.system.run_until_idle();
  world.pass(SHORT * 2);
  assert!(loggers_stopped || ended.is_completed(), "the run goes on after {line:?}");
  let (level, text) = match line {
    | Line::ShutdownRuns => (LogLevel::Info, "Running CoordinatedShutdown with reason ["),
    | Line::ShutdownPhaseDisabled => (LogLevel::Info, "Phase [a] disabled through configuration, skipping [1] tasks."),
    | Line::ShutdownTaskFailed => (LogLevel::Warning, "Task [task] failed in phase [a]: boom"),
    | Line::ShutdownTaskThrew => {
      (LogLevel::Warning, "Task [task] in phase [a] threw an exception before its future could be constructed: ")
    },
    | _ => (LogLevel::Warning, "Coordinated shutdown phase [a] timed out after 20 milliseconds"),
  };
  expected(level, text)
}

/// The log of the system, and one that a user makes with the filter of the system.
fn system_line(world: &mut World, line: Line, loggers_stopped: bool) -> Expected {
  if loggers_stopped {
    world.end();
  }
  world.recorder.open();
  if line == Line::Configuration {
    world.system.log_configuration();
    return expected(LogLevel::Info, "");
  }
  let stream = world.system.event_stream();
  let log = LogPublisher::with_filter(&stream, Source::Application.text(), LogClass::ACTOR, stream.logging_filter());
  log.log::<&str>(LogLevel::Info, "a line of the application", &[]);
  expected(LogLevel::Info, "a line of the application")
}

fn test_actor_line(world: &mut World) -> Expected {
  world.recorder.open();
  let supervisor = world.system.dead_letters();
  let props = Props::new(|| Deaf).with_dispatcher(DEFAULT_DISPATCHER_ID);
  TestActorRef::from_props_with_supervisor_and_name(&mut world.system, props, &supervisor, "child")
    .expect("the test actor starts");
  expected(LogLevel::Error, "trying to attach child child to unknown type of supervisor")
}

fn resolved_line(world: &mut World) -> Expected {
  world.recorder.open();
  drop(world.system.resolve_actor_ref_str("no path"));
  expected(LogLevel::Debug, "Resolve (deserialization) of unknown (invalid) path [no path]")
}

fn guardian_line(world: &mut World, line: Line) -> Expected {
  let (guardian, text) = match line {
    | Line::GuardianFailed => ("/user", "guardian failed, shutting down system"),
    | _ => ("/", "guardian Actor[fraktor://KernelLog/] failed, shutting down!"),
  };
  let guardian = world.system.resolve_actor_ref_str(&path(guardian));
  world.recorder.open();
  guardian.tell(Kill, world.system.dead_letters());
  world.system.run_until_idle();
  expected(LogLevel::Error, text)
}

struct Accept;

impl Receive for Accept {
  fn is_defined_at(&self, _: &ActorContext<'_>, _: &Message) -> bool {
    true
  }

  fn apply(&mut self, _: &mut ActorContext<'_>, _: Message) {}
}

/// Logs what it receives, and fails on "fail".
struct Logged(Option<Box<dyn Receive>>);

impl Actor for Logged {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0 = Some(LoggingReceive::apply(context, Box::new(Accept)));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if word(&message) == Some("fail") {
      return Err(ActorError::message("boom"));
    }
    self.0.as_mut().expect("the actor has started").receive(context, message);
    Ok(())
  }
}

fn cell_line(world: &mut World, line: Line) -> Expected {
  let actor: ActorRef = world.system.actor_of(Props::new(|| Logged(None)));
  world.system.run_until_idle();
  if line == Line::DeadLetterLogged {
    world.system.stop(&actor);
    world.system.run_until_idle();
  }
  world.recorder.open();
  actor.tell(if line == Line::CellFailed { "fail" } else { "hello" }, world.system.dead_letters());
  world.system.run_until_idle();
  let (level, text) = match line {
    | Line::CellFailed => (LogLevel::Error, "boom"),
    | Line::ReceiveLogged => (LogLevel::Debug, "received handled message"),
    | _ => (LogLevel::Info, "Message ["),
  };
  expected(level, text)
}

fn dispatcher_line(world: &mut World) -> Expected {
  world.recorder.open();
  world.system.execution_context().report_failure(Some("lost"));
  expected(LogLevel::Error, "lost")
}
