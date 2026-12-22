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

// The red test of #336 for `Kill` (design of #234, section 11.13.20, T6).
//
// Pekko v2.0.0 has `case object Kill` (`Actor.scala:68`); an actor that
// receives it throws `ActorKilledException("Kill")` (`ActorCell.scala:594`,
// `Actor.scala:177`). When the restart that follows fails in `preRestart`, the
// `PreRestartException` names both classes
// (`exception in preRestart(class ...ActorKilledException, class ...Kill$)`,
// `Actor.scala:225-236`). The port writes the Rust type names of the public
// `Kill` and `ActorKilledException` there, so the expected sentence is built
// from `core::any::type_name::<T>()`.
//
// Until those two public types exist, this file does not compile. That compile
// error is the intended red. It sits apart from the other #336 tests
// (`pre_restart_exception_spec.rs`) so that their binary still builds.
//
// "Exactly one" and "none" are read from the event stream, not from a filter,
// so the test means the same thing before and after #382.

use core::any::type_name;
use core::time::Duration;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::error::ActorKilledException;
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
const SPEC_SYSTEM_NAME: &str = "PreRestartExceptionKillSpec";

const PRE_RESTART_EXCEPTION: &str = "PreRestartException";

const ACTOR_KILLED_EXCEPTION: &str = "ActorKilledException";

fn default_timeout() -> Duration {
  Duration::from_secs(3)
}

struct Ping;

#[derive(Clone)]
struct Pong;

/// One `Error` read from the event stream.
#[derive(Clone, Debug)]
struct SeenError {
  cause_name: Option<String>,
  cause_message: Option<String>,
  log_source: String,
  message: String,
}

type SeenErrors = Arc<Mutex<Vec<SeenError>>>;

/// Subscribes a recorder of every `Error` to the system's event stream.
fn subscribe_errors(system: &mut ActorSystem) -> SeenErrors {
  let seen: SeenErrors = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&seen);
  let listener = system.function_ref("errors", move |_sender: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<Error>() {
      sink.lock().unwrap().push(SeenError {
        cause_name: error.cause_name().map(String::from),
        cause_message: error.cause_message().map(String::from),
        log_source: String::from(error.log_source()),
        message: String::from(error.message().expect("the event carries a message")),
      });
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());
  seen
}

fn errors_named(seen: &SeenErrors, cause_name: &str) -> Vec<SeenError> {
  seen.lock().unwrap().iter().filter(|error| error.cause_name.as_deref() == Some(cause_name)).cloned().collect()
}

// Original: the `Supervisor` helper of `actor-tests/.../Supervisor.scala`,
// which answers a `Props` with a child it starts under its own strategy.
struct Supervisor {
  strategy: SupervisorStrategy,
}

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Ok(());
    };
    let child = context.actor_of(props.clone(), "killed").expect("the supervisor starts its child");
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  // Original: `override def preRestart(cause: Throwable, msg: Option[Any]): Unit = {}`
  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }
}

// Answers `Ping`, reports its `pre_restart` and `post_stop`, and panics in
// `pre_restart`.
struct Killed {
  probe: ActorRef,
}

impl Actor for Killed {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Ping>() {
      context.sender().tell(Pong, context.self_ref());
    };
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.probe.tell("pre_restart", self.probe.clone());
    panic!("Don't wanna!");
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.probe.tell("post_stop", self.probe.clone());
    Ok(())
  }
}

/// Starts a `Killed` child under a supervisor with `strategy`, sends it `Kill`,
/// and returns the spec, the recorded errors, and the child.
fn kill_under(strategy: SupervisorStrategy) -> (FraktorSpec, SeenErrors, ActorRef) {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let seen = subscribe_errors(spec.system_mut());
  let probe = spec.test_actor();
  let supervisor = spec.system_mut().actor_of(Props::new(move || Supervisor { strategy: strategy.clone() }));
  supervisor.tell(
    {
      let probe = probe.clone();
      Props::new(move || Killed { probe: probe.clone() })
    },
    probe.clone(),
  );
  spec.system_mut().run_until_idle();
  let killed = spec.expect_msg_type::<ActorRef>();

  killed.tell(Kill, probe);
  spec.system_mut().run_until_idle();
  (spec, seen, killed)
}

#[test]
fn a_pre_restart_exception_after_kill_names_actor_killed_exception_and_kill() {
  // T6. Original strategy: `ActorLifeCycleSpec.scala:53`,
  // `OneForOneStrategy(maxNrOfRetries = 3)(List(classOf[Exception]))`, under
  // which `restarter ! Kill` restarts the child (`:62-77`). The child's
  // `preRestart` fails, the failure is published, and the restart goes on.
  let (mut spec, seen, killed) = kill_under(SupervisorStrategy::one_for_one(3));

  spec.expect_msg_within(default_timeout(), &"pre_restart");
  let pre_restart = errors_named(&seen, PRE_RESTART_EXCEPTION);
  assert_eq!(pre_restart.len(), 1, "{:?}", seen.lock().unwrap());
  let expected = format!(
    "{}: exception in preRestart(class {}, class {})",
    killed.path(),
    type_name::<ActorKilledException>(),
    type_name::<Kill>()
  );
  assert_eq!(pre_restart[0].cause_message.as_deref(), Some(expected.as_str()));
  assert_eq!(pre_restart[0].log_source, killed.path().to_string());
  assert_eq!(pre_restart[0].message, "Don't wanna!");

  killed.tell(Ping, spec.test_actor());
  spec.system_mut().run_until_idle();
  spec.expect_msg_type::<Pong>();
  spec.terminate();
}

#[test]
fn kill_under_the_default_strategy_stops_the_child_without_a_pre_restart_exception() {
  // T6, the control. `actor/FaultHandling.scala:218-223`: the default decider
  // stops on `ActorKilledException`, so `preRestart` never runs. One
  // `ActorKilledException` whose message is "Kill" is published, and no
  // `PreRestartException`.
  let (mut spec, seen, killed) = kill_under(SupervisorStrategy::default_strategy());

  spec.expect_msg_within(default_timeout(), &"post_stop");
  assert!(spec.system_mut().is_actor_terminated(&killed));
  assert_eq!(errors_named(&seen, PRE_RESTART_EXCEPTION).len(), 0, "{:?}", seen.lock().unwrap());
  let killed_errors = errors_named(&seen, ACTOR_KILLED_EXCEPTION);
  assert_eq!(killed_errors.len(), 1, "{:?}", seen.lock().unwrap());
  assert_eq!(killed_errors[0].message, "Kill");
  spec.terminate();
}
