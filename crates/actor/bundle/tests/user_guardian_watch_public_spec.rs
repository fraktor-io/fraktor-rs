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

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated, UnhandledMessage};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
type Trace = Arc<Mutex<Vec<String>>>;
fn record(trace: &Trace, message: impl Into<String>) {
  trace.lock().unwrap().push(message.into());
}

struct Child {
  trace: Trace,
}
impl Actor for Child {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.trace, format!("start {}", context.self_ref().path()));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "ping" {
      record(&self.trace, format!("ping {}", context.self_ref().path()));
    };
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    record(&self.trace, format!("stop {}", context.self_ref().path()));
    Ok(())
  }
}
fn child_props(trace: &Trace) -> Props {
  let trace = trace.clone();
  Props::new(move || Child { trace: trace.clone() })
}
struct Observer {
  target: ActorRef,
  user: ActorRef,
  trace: Trace,
  notice: Option<Terminated>,
}
impl Actor for Observer {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(notice) = message.downcast_ref::<Terminated>().filter(|notice| notice.target() == &self.target) {
      self.notice = Some(notice.clone());
      record(&self.trace, "observer Terminated(C)");
    } else if let Some(notice) = message.downcast_ref::<UnhandledMessage>() {
      if notice.recipient() == &self.user
        && notice.message().downcast_ref::<Terminated>().is_some_and(|terminated| terminated.target() == &self.target)
      {
        record(&self.trace, "ordinary Terminated(C) reached /user");
      }
    } else if message.downcast_ref::<&str>() == Some(&"control") {
      self.user.tell(self.notice.as_ref().unwrap().clone(), context.self_ref());
    };
    Ok(())
  }
}
fn watch_probe(unwatch: bool) {
  let trace: Trace = Arc::new(Mutex::new(Vec::new()));
  let c_slot = Arc::new(Mutex::new(None::<ActorRef>));
  let slot = c_slot.clone();
  let observed = trace.clone();
  let setup = ActorSystemSetup::empty().with_setup(GuardianSupervisorStrategy::new(move || {
    let slot = slot.clone();
    let observed = observed.clone();
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, _| {
      let c = slot.lock().unwrap().clone().expect("C ready");
      match child.path().name() {
        | "a" => {
          assert!(!context.is_watching(&c));
          context.watch(&c).expect("a first watch is accepted");
          record(&observed, format!("hook A watches C: {}", context.is_watching(&c)));
        },
        | "b" => {
          record(&observed, format!("hook B sees C: {}", context.is_watching(&c)));
          if unwatch {
            context.unwatch(&c);
            record(&observed, format!("hook B after unwatch C: {}", context.is_watching(&c)));
          }
        },
        | "c" => record(&observed, "hook C"),
        | _ => {},
      }
    })
  }));
  let mut sys = ActorSystem::with_setup("WatchBoundary", Arc::new(ChannelBoundary::new()), setup);
  let c = sys.actor_of_named(child_props(&trace), "c").unwrap();
  *c_slot.lock().unwrap() = Some(c.clone());
  let a = sys.actor_of_named(child_props(&trace), "a").unwrap();
  let b = sys.actor_of_named(child_props(&trace), "b").unwrap();
  let held_c = c.clone();
  let held_trace = trace.clone();
  let root = ActorPath::from_string("fraktor://WatchBoundary").unwrap();
  let system_guardian = sys.resolve_actor_ref(&root.with_child("system"));
  let user_guardian = sys.resolve_actor_ref(&root.with_child("user"));
  let observer = sys
    .downgrade()
    .try_spawn_child(
      &system_guardian,
      Props::new(move || Observer {
        target: held_c.clone(),
        user: user_guardian.clone(),
        trace: held_trace.clone(),
        notice: None,
      }),
      Some("notice-observer"),
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  assert!(sys.event_stream().subscribe(Some(observer.clone()), EventClass::of::<UnhandledMessage>()));
  let shutdown_trace = trace.clone();
  sys.register_on_termination(move || record(&shutdown_trace, "system stopped")).unwrap();
  sys.run_until_idle();
  for child in [&a, &b, &c] {
    sys.stop(child);
    sys.run_until_idle();
    assert!(sys.is_actor_terminated(child));
  }
  let before_control = trace.lock().unwrap().clone();
  let stopped = sys.is_terminated();
  let mut barrier_ping = None;
  if !stopped {
    let barrier = sys.actor_of_named(child_props(&trace), "barrier").unwrap();
    barrier.tell("ping", sys.dead_letters());
    sys.run_until_idle();
    barrier_ping = Some(format!("ping {}", barrier.path()));
    observer.tell("control", sys.dead_letters());
    sys.run_until_idle();
  }
  let entries = trace.lock().unwrap().clone();
  let count = |event: &str| entries.iter().filter(|entry| entry.as_str() == event).count();
  eprintln!("unwatch={unwatch}, automatically stopped={stopped}, events={entries:?}");
  assert_eq!(count("hook A watches C: true"), 1);
  assert_eq!(count("hook C"), 1);
  assert_eq!(count("observer Terminated(C)"), 1);
  assert!(!before_control.iter().any(|entry| entry == "ordinary Terminated(C) reached /user"));
  if let Some(ping) = barrier_ping {
    assert_eq!(count(&ping), 1);
    assert_eq!(count("ordinary Terminated(C) reached /user"), 0);
    assert!(!sys.is_terminated(), "the copied notice must not stop /user");
    sys.stop(&observer);
    sys.terminate();
  }
  assert_eq!(count("hook B sees C: true"), 1, "A's watch must outlive its hook");
  if unwatch {
    assert_eq!(count("hook B after unwatch C: false"), 1);
    assert!(!stopped, "cancellation must keep /user alive");
    assert_eq!(count("system stopped"), 0);
  } else {
    assert!(stopped, "C's genuine termination notice must stop /user and the system");
    assert_eq!(count("system stopped"), 1);
  }
}

#[test]
fn watch_persists_across_hooks() {
  watch_probe(false);
}

#[test]
fn unwatch_in_later_hook() {
  watch_probe(true);
}
