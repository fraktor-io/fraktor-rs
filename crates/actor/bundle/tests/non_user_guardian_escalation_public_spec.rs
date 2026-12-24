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

use std::{
  any::Any,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{Error, EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, FailureKind, RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::panic;
type Trace = Arc<Mutex<Vec<String>>>;

#[derive(Clone)]
struct FailureSentinel(Arc<()>);

struct Probe {
  trace: Trace,
  fail_start: Arc<Mutex<Option<FailureSentinel>>>,
}

struct SpawnChild {
  props: Props,
  strategy: SupervisorStrategy,
  child: Arc<Mutex<Option<ActorRef>>>,
}

struct UpperFailureTrace(Trace);

impl EventSink for UpperFailureTrace {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      record(&self.0, format!("error {} {}", event.log_source(), event.message().unwrap_or("null")));
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn record(trace: &Trace, entry: String) {
  trace.lock().unwrap().push(entry);
}

impl Actor for Probe {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.trace, format!("start {}", context.self_ref().path()));
    let cause = self.fail_start.lock().unwrap().take();
    if let Some(cause) = cause {
      panic::panic_any(cause);
    };
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<SpawnChild>() {
      let child = context.actor_of_with_strategy(command.props.clone(), command.strategy.clone());
      *command.child.lock().unwrap() = Some(child);
    } else if let Some(cause) = message.downcast_ref::<FailureSentinel>() {
      panic::panic_any(cause.clone());
    } else if message == "ping" {
      record(&self.trace, format!("ping {}", context.self_ref().path()));
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.trace, format!("stop {}", context.self_ref().path()));
    Ok(())
  }
}

fn props(trace: &Trace, fail_start: Option<FailureSentinel>) -> Props {
  let trace = trace.clone();
  let fail_start = Arc::new(Mutex::new(fail_start));
  Props::new(move || Probe { trace: trace.clone(), fail_start: fail_start.clone() })
}

fn escalate(trace: &Trace, stage: &'static str) -> SupervisorStrategy {
  let trace = trace.clone();
  SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(move |actor, cause| {
    record(&trace, format!("{stage} {:?} {}", cause.kind(), actor.path()));
    Directive::Escalate
  })
}

fn exercise(system_branch: bool, relay: bool, initialize: bool) {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off)).and(
    LoggersSetup::defaults()
      .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
  );
  let mut system = ActorSystem::with_setup("NonUserEscalate", Arc::new(ChannelBoundary::new()), setup);
  let root = ActorPath::from_string("fraktor://NonUserEscalate").unwrap();
  let guardian = system.resolve_actor_ref(&if system_branch { root.with_child("system") } else { root });
  let trace = Trace::default();
  system.set_event_sink(Arc::new(UpperFailureTrace(trace.clone())));
  let terminated = trace.clone();
  system.register_on_termination(move || record(&terminated, "system stopped".to_string())).unwrap();

  let errors = Arc::new(Mutex::new(Vec::<Error>::new()));
  let errors_in = errors.clone();
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      errors_in.lock().unwrap().push(error.clone());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));

  let weak = system.downgrade();
  let sibling = weak
    .try_spawn_child(&guardian, props(&trace, None), Some("sibling"), SupervisorStrategy::default_strategy())
    .unwrap();
  let unrelated = system.actor_of_named(props(&trace, None), "unrelated").unwrap();
  system.run_until_idle();

  let cause = FailureSentinel(Arc::new(()));
  let failing_props = props(&trace, initialize.then(|| cause.clone()));
  let outside = escalate(&trace, "outer");
  let (subject, failing, inner_sibling) = if relay {
    let parent = weak.try_spawn_child(&guardian, props(&trace, None), Some("relay"), outside).unwrap();
    system.run_until_idle();
    let healthy = Arc::new(Mutex::new(None));
    parent.tell(
      SpawnChild {
        props: props(&trace, None),
        strategy: SupervisorStrategy::default_strategy(),
        child: healthy.clone(),
      },
      system.dead_letters(),
    );
    system.run_until_idle();
    let healthy_ref = healthy.lock().unwrap().clone().expect("relay created its healthy child");
    let child = Arc::new(Mutex::new(None));
    parent.tell(
      SpawnChild { props: failing_props, strategy: escalate(&trace, "inner"), child: child.clone() },
      system.dead_letters(),
    );
    system.run_until_idle();
    let failing = child.lock().unwrap().clone().expect("relay created the failing child");
    (parent, failing, Some(healthy_ref))
  } else {
    let failing = weak.try_spawn_child(&guardian, failing_props, Some("failing"), outside).unwrap();
    system.run_until_idle();
    (failing.clone(), failing, None)
  };
  if !initialize {
    failing.tell(cause.clone(), system.dead_letters());
    system.run_until_idle();
  }

  subject.tell("ping", system.dead_letters());
  failing.tell("ping", system.dead_letters());
  system.run_until_idle();
  let entries = trace.lock().unwrap().clone();
  let captured = errors.lock().unwrap().clone();
  let system_done = system.is_terminated();
  let subject_done = system.is_actor_terminated(&subject);
  let failing_done = system.is_actor_terminated(&failing);
  let kind = if initialize { FailureKind::Initialization } else { FailureKind::MessageHandling };
  eprintln!(
    "branch={system_branch} relay={relay} kind={kind:?} terminal={system_done}/{subject_done}/{failing_done};      trace={entries:?}; errors={:?}",
    captured.iter().map(|e| (e.log_source(), e.message(), e.cause_name(), e.cause_message())).collect::<Vec<_>>(),
  );

  let outer = format!("outer {kind:?} {}", subject.path());
  let inner = format!("inner {kind:?} {}", failing.path());
  let count = |entry: &str| entries.iter().filter(|seen| seen.as_str() == entry).count();
  assert_eq!(count(&outer), 1, "the non-user guardian must actually select Escalate");
  if relay {
    assert_eq!(count(&inner), 1);
    assert!(entries.iter().position(|entry| entry == &inner) < entries.iter().position(|entry| entry == &outer));
  }
  for actor in [&sibling, &unrelated, &subject, &failing].into_iter().chain(inner_sibling.as_ref()) {
    assert_eq!(count(&format!("start {}", actor.path())), 1, "no actor is restarted");
  }
  assert!(subject_done && failing_done, "the selected escalation must reach an upper stop");
  // The escalation makes the guardian itself fail. A failure of `/system` ends the system. One
  // of `/` stops every actor, but nothing completes the termination, so no callback runs
  // (`ActorRefProvider.scala:462-468`, `:483-490`, `ActorSystem.scala:1340-1342`).
  assert_eq!(system_done, system_branch);
  assert_eq!(count("system stopped"), usize::from(system_branch));
  assert_eq!(count(&format!("ping {}", subject.path())), 0, "a stopped supervisor target must not resume");
  assert_eq!(count(&format!("ping {}", failing.path())), 0, "the original child must not resume either");
  let upper_notice = entries
    .iter()
    .position(|entry| entry.starts_with("error LocalActorRefProvider "))
    .expect("the upper supervisor published");
  let outer_selection = entries.iter().position(|entry| entry == &outer).unwrap();
  assert!(outer_selection < upper_notice);
  assert_eq!(entries.iter().filter(|entry| entry.starts_with("error LocalActorRefProvider ")).count(), 1);
  for actor in [&sibling, &unrelated].into_iter().chain(inner_sibling.as_ref()) {
    assert!(system.is_actor_terminated(actor));
    let stopped = format!("stop {}", actor.path());
    assert_eq!(count(&stopped), 1);
    assert!(upper_notice < entries.iter().position(|entry| entry == &stopped).unwrap());
  }
  let completion = system.when_terminated().result();
  assert_eq!(completion.map(|outcome| outcome.is_ok()), system_branch.then_some(true));
  let provider_error =
    captured.iter().find(|error| error.log_source() == "LocalActorRefProvider").expect("upper failure notification");
  assert_eq!(
    provider_error.with_cause_ref::<FailureSentinel, _>(|observed| Arc::ptr_eq(&cause.0, &observed.0)),
    Ok(Some(true)),
  );
  if initialize {
    assert_eq!(provider_error.cause_name(), Some("ActorInitializationException"));
    let path = failing.path().to_string();
    assert!(captured.iter().any(|error| {
      error.cause_name() == Some("ActorInitializationException")
        && error.cause_message().is_some_and(|message| message.contains(&path))
    }));
  } else if !system_branch {
    let path = failing.path().to_string();
    assert!(provider_error.cause_message().is_some_and(|message| message.starts_with(&format!("{path}:"))));
  }
}

#[test]
fn system_direct_receive() {
  exercise(true, false, false);
}
#[test]
fn system_direct_initialization() {
  exercise(true, false, true);
}
#[test]
fn system_relay_receive() {
  exercise(true, true, false);
}
#[test]
fn system_relay_initialization() {
  exercise(true, true, true);
}
#[test]
fn root_direct_receive() {
  exercise(false, false, false);
}
#[test]
fn root_direct_initialization() {
  exercise(false, false, true);
}
#[test]
fn root_relay_receive() {
  exercise(false, true, false);
}
#[test]
fn root_relay_initialization() {
  exercise(false, true, true);
}

struct FailsAfterRestart(Arc<Mutex<Option<FailureSentinel>>>);

impl Actor for FailsAfterRestart {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "restart", "start a restart");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let cause = self.0.lock().unwrap().take();
    if let Some(cause) = cause {
      panic::panic_any(cause);
    };
    Ok(())
  }
}

/// Lets a child of a guardian fail, and then fail again in its `post_restart`.
///
/// `/system` has the default strategy whatever its children were given
/// (`ActorRefProvider.scala:539`, `:598`). It restarts the child, and stops it for the
/// second failure, because a `PostRestartException` is an `ActorInitializationException`
/// (`Actor.scala:247-251`, `FaultHandling.scala:218-223`). The system goes on. `/` has no
/// strategy here, so the one of its first child decides and escalates.
fn exercise_post_restart(system_branch: bool) {
  let setup = ActorSystemSetup::empty()
    .and(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
    .and(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .and(
      LoggersSetup::defaults()
        .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
  let mut system = ActorSystem::with_setup("PostRestartEscalate", Arc::new(ChannelBoundary::new()), setup);
  let root = ActorPath::from_string("fraktor://PostRestartEscalate").unwrap();
  let guardian = system.resolve_actor_ref(&if system_branch { root.with_child("system") } else { root });
  let errors = Arc::new(Mutex::new(Vec::<Error>::new()));
  let captured = errors.clone();
  let listener = system.function_ref("restartErrors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      captured.lock().unwrap().push(error.clone());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));

  let trace = Trace::default();
  let selected = trace.clone();
  let strategy = SupervisorStrategy::one_for_one(3).with_decider(move |child, cause| {
    record(&selected, format!("{:?} {}", cause.kind(), child.path()));
    if cause.kind() == FailureKind::PostRestart {
      Directive::Escalate
    } else {
      Directive::Restart
    }
  });
  let token = FailureSentinel(Arc::new(()));
  let payload = Arc::new(Mutex::new(Some(token.clone())));
  let child = system
    .downgrade()
    .try_spawn_child(&guardian, Props::new(move || FailsAfterRestart(payload.clone())), Some("child"), strategy)
    .unwrap();
  system.run_until_idle();
  child.tell("restart", system.dead_letters());
  system.run_until_idle();

  let path = child.path().to_string();
  let asked =
    if system_branch { vec![] } else { vec![format!("MessageHandling {path}"), format!("PostRestart {path}")] };
  assert_eq!(*trace.lock().unwrap(), asked, "what the strategy given for the child was asked");
  let errors = errors.lock().unwrap();
  eprintln!(
    "branch={system_branch} PostRestart selected; terminal={}; provider={:?}",
    system.is_terminated(),
    errors
      .iter()
      .filter(|error| error.log_source() == "LocalActorRefProvider")
      .map(LogEvent::cause_message)
      .collect::<Vec<_>>()
  );
  assert!(system.is_actor_terminated(&child));
  let provider = errors.iter().filter(|error| error.log_source() == "LocalActorRefProvider").collect::<Vec<_>>();
  if system_branch {
    assert!(!system.is_terminated(), "the child of /system stops alone");
    assert_eq!(provider.len(), 0, "no guardian has failed");
  } else {
    assert_eq!(system.when_terminated().result(), None, "a failure of / completes nothing");
    assert_eq!(provider.len(), 1);
    assert_eq!(
      provider[0].with_cause_ref::<FailureSentinel, _>(|failure| Arc::ptr_eq(&token.0, &failure.0)),
      Ok(Some(true)),
    );
  }
  assert!(errors.iter().any(|error| {
    error.cause_name() == Some("PostRestartException")
      && error
        .cause_message()
        .is_some_and(|message| message.contains(&path) && message.contains("exception in postRestart(class &str)"))
  }));
}

#[test]
fn system_post_restart() {
  exercise_post_restart(true);
}

#[test]
fn root_post_restart() {
  exercise_post_restart(false);
}
