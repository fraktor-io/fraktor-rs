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

// Regression tests for #396: `/user` guardian strategy's `handleChildTerminated`
// hook (R1-R8 plus M1 mixed failure-then-normal-stop sender non-leak test).
//
// Mirrors Pekko v2.0.0 `ActorRefProvider.scala` (`:517-529`, `:534`, `:539`,
// `:565-606`) and `dungeon/FaultHandling.scala` (`:205`, `:247-276`, `:306`,
// `:327-351`).

use core::any::Any;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, GuardianSupervisorStrategy, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;

use core::any::TypeId;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::logging;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SYSTEM_NAME: &str = "UserGuardianHook";
const HOOK_FAILED_CAUSE: &str = "IllegalStateException";
const HOOK_FAILED_MESSAGE: &str = "handleChildTerminated failed";
const GUARDIAN_FAILED_MESSAGE: &str = "guardian failed, shutting down system";

#[derive(Clone, Debug, PartialEq, Eq)]
struct HookCall {
  self_ref: ActorRef,
  sender: ActorRef,
  child: ActorRef,
  siblings: Vec<ActorRef>,
}

type HookLog = Arc<Mutex<Vec<HookCall>>>;

#[derive(Clone, Debug, PartialEq, Eq)]
struct ErrorRecord {
  source: String,
  cause: String,
  cause_type_id: Option<TypeId>,
  message: String,
}

#[derive(Default)]
struct ErrorSink {
  errors: Mutex<Vec<ErrorRecord>>,
}

impl ErrorSink {
  fn snapshot(&self) -> Vec<ErrorRecord> {
    self.errors.lock().unwrap().clone()
  }
}

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.errors.lock().unwrap().push(ErrorRecord {
        source: event.log_source().to_string(),
        cause: event.cause_name().unwrap_or("").to_string(),
        cause_type_id: event.cause_type_id(),
        message: event.message().expect("the event carries a message").to_string(),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct Worker {
  pings: Arc<AtomicUsize>,
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(cmd) = message.downcast_ref::<&'static str>() {
      match *cmd {
        | "stop-self" => context.stop(&context.self_ref()),
        | "die" => panic!("worker boom"),
        | "ping" => {
          self.pings.fetch_add(1, Ordering::SeqCst);
        },
        | other => panic!("unexpected worker command {other}"),
      }
    };
    Ok(())
  }
}

fn worker_props() -> Props {
  let pings = Arc::new(AtomicUsize::new(0));
  Props::new(move || Worker { pings: Arc::clone(&pings) })
}

fn counting_worker_props(pings: &Arc<AtomicUsize>) -> Props {
  let pings = Arc::clone(pings);
  Props::new(move || Worker { pings: Arc::clone(&pings) })
}

struct FailingStartWorker;

impl Actor for FailingStartWorker {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    panic!("pre_start boom");
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct ParentActor {
  strategy: SupervisorStrategy,
  spawned: Arc<Mutex<Vec<ActorRef>>>,
}

impl Actor for ParentActor {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.strategy.clone()
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(name) = message.downcast_ref::<&'static str>() {
      let child = context.actor_of(worker_props(), name).expect("parent spawns child");
      self.spawned.lock().unwrap().push(child);
    };
    Ok(())
  }
}

fn system_with_guardian_strategy<F>(create: F) -> ActorSystem
where
  F: Fn() -> SupervisorStrategy + Send + Sync + 'static,
{
  let setup = ActorSystemSetup::empty()
    .with_setup(GuardianSupervisorStrategy::new(create))
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(logging::LogLevel::Off))
    .with_setup(
      LoggersSetup::defaults()
        .with_loggers(vec![fraktor_actor_kernel::kernel::actor::logging::LoggerSpec::standard_out_logger()]),
    );
  ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup)
}

fn guardian_ref(system: &ActorSystem, name: &str) -> ActorRef {
  let path = ActorPath::from_string(&format!("fraktor://{SYSTEM_NAME}")).expect("root path parses").with_child(name);
  system.resolve_actor_ref(&path)
}

fn record_call(log: &HookLog, context: &ActorContext<'_>, child: &ActorRef, siblings: &[ActorRef]) {
  log.lock().unwrap().push(HookCall {
    self_ref: context.self_ref(),
    sender: context.sender(),
    child: child.clone(),
    siblings: siblings.to_vec(),
  });
}

#[test]
fn unhandled_user_receive_clears_failed_sender_before_later_self_stop() {
  use fraktor_actor_kernel::kernel::actor::{Terminated, UnhandledMessage};
  use fraktor_actor_kernel::kernel::event::EventClass;

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&calls);
  let mut system = system_with_guardian_strategy(move || {
    let captured = Arc::clone(&captured);
    SupervisorStrategy::stopping_strategy().with_child_terminated(move |context, child, siblings| {
      record_call(&captured, context, child, siblings);
    })
  });
  let user = guardian_ref(&system, "user");
  let dead_letters = system.dead_letters();
  let a = system.actor_of_named(worker_props(), "a").expect("A starts");
  let b = system.actor_of_named(worker_props(), "b").expect("B starts");
  let notifications = Arc::new(Mutex::new(Vec::new()));
  let watched = Arc::clone(&notifications);
  let received = Arc::new(Mutex::new(Vec::new()));
  let observed = Arc::clone(&received);
  let observed_hooks = Arc::clone(&calls);
  let observer = system.function_ref("receipt-and-termination-observer", move |sender, message| {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      watched.lock().unwrap().push((
        notice.target().clone(),
        sender.cloned().expect("Terminated carries the ended actor"),
        observed_hooks.lock().unwrap().len(),
      ));
    } else if let Some(event) = message.downcast_ref::<UnhandledMessage>() {
      observed.lock().unwrap().push((
        event.message().downcast_ref::<&'static str>().copied(),
        event.sender().clone(),
        event.recipient().clone(),
      ));
    }
  });
  system.watch(&observer, &a);
  system.watch(&observer, &b);
  assert!(system.event_stream().subscribe(Some(observer), EventClass::of::<UnhandledMessage>()));
  system.run_until_idle();

  a.tell("die", dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert_eq!(notifications.lock().unwrap().as_slice(), &[(a.clone(), a.clone(), 1)]);

  user.tell("ordinary-unhandled", dead_letters.clone());
  system.run_until_idle();
  assert_eq!(received.lock().unwrap().as_slice(), &[(Some("ordinary-unhandled"), dead_letters.clone(), user.clone())]);
  assert!(!system.is_actor_terminated(&b));
  assert_eq!(calls.lock().unwrap().len(), 1);

  b.tell("stop-self", dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&b));
  assert_eq!(notifications.lock().unwrap().as_slice(), &[(a.clone(), a.clone(), 1), (b.clone(), b.clone(), 2)]);

  let recorded = calls.lock().unwrap();
  assert_eq!(recorded.len(), 2);
  assert_eq!(recorded[0], HookCall { self_ref: user.clone(), sender: a.clone(), child: a, siblings: vec![b.clone()] });
  assert_eq!(recorded[1].self_ref, user);
  assert_eq!(recorded[1].child, b);
  assert!(recorded[1].siblings.is_empty());
  assert_eq!(recorded[1].sender, dead_letters, "B's hook sender after /user received the unhandled message");
}

// R1: normal stop of a top-level actor (both `ActorSystem::stop` and self-stop)
// invokes `/user`'s `handleChildTerminated` hook once with `self=/user`,
// `child`, empty `siblings`, and `sender=dead_letters`.
#[test]
fn r1_user_guardian_child_terminated_hook_runs_on_normal_stop() {
  for self_stop in [false, true] {
    let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let mut system = system_with_guardian_strategy(move || {
      let captured = Arc::clone(&captured);
      SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, siblings| {
        record_call(&captured, context, child, siblings);
      })
    });
    let user = guardian_ref(&system, "user");
    let dead_letters = system.dead_letters();
    let a = system.actor_of_named(worker_props(), "a").expect("a starts");
    system.run_until_idle();

    if self_stop {
      a.tell("stop-self", dead_letters.clone());
    } else {
      system.stop(&a);
    }
    system.run_until_idle();

    assert!(system.is_actor_terminated(&a), "a did not terminate (self_stop={self_stop})");
    let recorded = calls.lock().unwrap().clone();
    assert_eq!(
      recorded,
      vec![HookCall { self_ref: user, sender: dead_letters, child: a, siblings: Vec::new() }],
      "unexpected hook calls (self_stop={self_stop})"
    );
  }
}

// R2: sequential termination of multiple top-level children created via both
// `try_spawn_user` (`a`, `b`) and `WeakActorSystem::spawn_child(&user, ...)` (`c`)
// passes remaining siblings in name order without the terminated child.
#[test]
fn r2_user_guardian_siblings_exclude_stopped_child_and_are_sorted_across_both_tables() {
  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&calls);
  let mut system = system_with_guardian_strategy(move || {
    let captured = Arc::clone(&captured);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, siblings| {
      record_call(&captured, context, child, siblings);
    })
  });
  let user = guardian_ref(&system, "user");
  let a = system.actor_of_named(worker_props(), "a").expect("a starts");
  let b = system.actor_of_named(worker_props(), "b").expect("b starts");
  let c = system.downgrade().spawn_child(&user, worker_props(), Some("c"), SupervisorStrategy::default_strategy());
  system.run_until_idle();

  system.stop(&a);
  system.run_until_idle();
  system.stop(&b);
  system.run_until_idle();
  system.stop(&c);
  system.run_until_idle();

  let recorded = calls.lock().unwrap().clone();
  assert_eq!(recorded.len(), 3, "expected 3 hook invocations: {recorded:?}");
  assert_eq!(recorded[0].child, a);
  assert_eq!(recorded[0].siblings, vec![b.clone(), c.clone()]);
  assert_eq!(recorded[1].child, b);
  assert_eq!(recorded[1].siblings, vec![c.clone()]);
  assert_eq!(recorded[2].child, c);
  assert!(recorded[2].siblings.is_empty(), "expected no siblings after last child stopped");
}

// R3: supervision `Stop` (both message-handling failure with `Stop` decider and
// `pre_start` failure) invokes `/user`'s hook with `sender() == failed_child`.
#[test]
fn r3_user_guardian_hook_runs_on_supervision_stop_with_failed_child_as_sender() {
  // (a) Message-handling failure decided as Stop
  {
    let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let mut system = system_with_guardian_strategy(move || {
      let captured = Arc::clone(&captured);
      SupervisorStrategy::default_strategy().with_decider(|_, _| Directive::Stop).with_child_terminated(
        move |context, child, siblings| {
          record_call(&captured, context, child, siblings);
        },
      )
    });
    let user = guardian_ref(&system, "user");
    let failing = system.actor_of_named(worker_props(), "failing").expect("failing starts");
    system.run_until_idle();

    failing.tell("die", system.dead_letters());
    system.run_until_idle();

    assert!(system.is_actor_terminated(&failing));
    let recorded = calls.lock().unwrap().clone();
    assert_eq!(
      recorded,
      vec![HookCall { self_ref: user, sender: failing.clone(), child: failing, siblings: Vec::new() }],
      "message failure Stop should pass failed child as sender"
    );
  }

  // (b) `pre_start` failure decided as Stop
  {
    let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let mut system = system_with_guardian_strategy(move || {
      let captured = Arc::clone(&captured);
      SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, siblings| {
        record_call(&captured, context, child, siblings);
      })
    });
    let user = guardian_ref(&system, "user");
    let failing = system.actor_of_named(Props::new(|| FailingStartWorker), "init-fail").expect("init-fail spawns");
    system.run_until_idle();

    assert!(system.is_actor_terminated(&failing));
    let recorded = calls.lock().unwrap().clone();
    assert_eq!(
      recorded,
      vec![HookCall { self_ref: user, sender: failing.clone(), child: failing, siblings: Vec::new() }],
      "pre_start failure Stop should pass failed child as sender"
    );
  }
}

// M1 (independent design review finding): after a top-level child `a` is
// stopped by supervision failure (setting `sender` to `a`), a subsequent
// normal stop of another top-level child `b` must see `dead_letters` as
// `sender()`, not the stale `a`.
#[test]
fn m1_normal_stop_after_supervision_stop_does_not_leak_previous_failed_sender() {
  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&calls);
  let mut system = system_with_guardian_strategy(move || {
    let captured = Arc::clone(&captured);
    SupervisorStrategy::stopping_strategy().with_child_terminated(move |context, child, siblings| {
      record_call(&captured, context, child, siblings);
    })
  });
  let user = guardian_ref(&system, "user");
  let dead_letters = system.dead_letters();
  let a = system.actor_of_named(worker_props(), "a").expect("a starts");
  let b = system.actor_of_named(worker_props(), "b").expect("b starts");
  system.run_until_idle();

  a.tell("die", dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));

  system.stop(&b);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&b));

  let recorded = calls.lock().unwrap().clone();
  assert_eq!(
    recorded,
    vec![
      HookCall { self_ref: user.clone(), sender: a.clone(), child: a, siblings: vec![b.clone()] },
      HookCall { self_ref: user, sender: dead_letters, child: b, siblings: Vec::new() },
    ],
    "normal stop after supervision stop leaked stale failed sender"
  );
}

#[cfg(all(feature = "std", feature = "test-support"))]
#[test]
fn failure_in_an_unhandled_callback_is_decided_after_the_guardians_receive() {
  use fraktor_actor_kernel::kernel::actor::supervision::FailureKind;
  use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
  use fraktor_actor_kernel::kernel::actor::UnhandledMessage;
  use fraktor_actor_kernel::kernel::event::EventClass;
  use fraktor_actor_port::supervision::RunOutcome;

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let decisions = Arc::new(Mutex::new(Vec::new()));
  let hooks = Arc::clone(&calls);
  let decided = Arc::clone(&decisions);
  let mut system = system_with_guardian_strategy(move || {
    let hooks = Arc::clone(&hooks);
    let decided = Arc::clone(&decided);
    SupervisorStrategy::default_strategy()
      .with_decider(move |child, cause| {
        decided.lock().unwrap().push((child.clone(), cause.kind()));
        match cause.kind() {
          | FailureKind::Initialization => Directive::Stop,
          | _ => Directive::Resume,
        }
      })
      .with_child_terminated(move |context, child, siblings| record_call(&hooks, context, child, siblings))
  });
  let user = guardian_ref(&system, "user");
  let dead_letters = system.dead_letters();
  let a = system.actor_of_named(worker_props(), "a").expect("A starts");
  system.run_until_idle();
  a.tell("die", dead_letters.clone());
  system.run_until_idle();
  assert_eq!(decisions.lock().unwrap().as_slice(), &[(a.clone(), FailureKind::MessageHandling)]);
  assert!(!system.is_actor_terminated(&a), "Resume leaves the first failure's sender in place");
  assert!(calls.lock().unwrap().is_empty());

  let created_in_callback = Arc::new(Mutex::new(None));
  let observed = Arc::clone(&created_in_callback);
  let decided = Arc::clone(&decisions);
  let weak = system.downgrade();
  let recipient = user.clone();
  let sender = dead_letters.clone();
  let subscriber = system.function_ref("fail-on-unhandled", move |_, message| {
    let event = message.downcast_ref::<UnhandledMessage>().expect("subscribed to UnhandledMessage");
    assert_eq!(event.message().downcast_ref::<&'static str>().copied(), Some("start-b-in-callback"));
    assert_eq!(event.recipient(), &recipient);
    assert_eq!(event.sender(), &sender);
    let b = weak
      .try_spawn_test_actor(None, Props::new(|| FailingStartWorker), Some("b"), ActorHandle::new())
      .expect("B is scheduled for creation");
    let outcome = weak.receive_directly(&b, Message::new("init"), sender.clone());
    assert!(matches!(outcome, RunOutcome::Failed { .. }));
    assert_eq!(decided.lock().unwrap().len(), 1, "B's failure waits for /user's next turn");
    assert!(observed.lock().unwrap().replace(b).is_none(), "the callback runs once");
  });
  assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<UnhandledMessage>()));
  system.run_until_idle();

  user.tell("start-b-in-callback", dead_letters);
  assert!(system.run_one(), "/user receives the ordinary message");
  let b = created_in_callback.lock().unwrap().take().expect("B failed before the callback returned");
  assert_eq!(decisions.lock().unwrap().as_slice(), &[(a.clone(), FailureKind::MessageHandling)]);
  assert!(calls.lock().unwrap().is_empty(), "B's termination is still queued");

  system.run_until_idle();
  assert_eq!(
    decisions.lock().unwrap().as_slice(),
    &[(a.clone(), FailureKind::MessageHandling), (b.clone(), FailureKind::Initialization)]
  );
  assert!(system.is_actor_terminated(&b));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: b.clone(), child: b, siblings: vec![a] }],
    "B's hook sees the sender recorded by the next guardian turn"
  );
}

// R4: inside `/user`'s hook, the stopped child's name is already released so
// `context.actor_of(props, same_name)` succeeds, the successor runs, and
// `context.child(sibling_name)` returns `Some(sibling)`.
#[test]
fn r4_user_guardian_hook_can_spawn_same_name_successor_and_lookup_sibling() {
  let successor_pings = Arc::new(AtomicUsize::new(0));
  let pings_for_hook = Arc::clone(&successor_pings);
  let spawned_once = Arc::new(AtomicBool::new(false));
  let spawned_flag = Arc::clone(&spawned_once);
  let observed_self_lookup: Arc<Mutex<Option<Option<ActorRef>>>> = Arc::new(Mutex::new(None));
  let observed_sibling_lookup: Arc<Mutex<Option<Option<ActorRef>>>> = Arc::new(Mutex::new(None));
  let replacement_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  let self_lookup_for_hook = Arc::clone(&observed_self_lookup);
  let sibling_lookup_for_hook = Arc::clone(&observed_sibling_lookup);
  let replacement_for_hook = Arc::clone(&replacement_slot);

  let mut system = system_with_guardian_strategy(move || {
    let pings_for_hook = Arc::clone(&pings_for_hook);
    let spawned_flag = Arc::clone(&spawned_flag);
    let self_lookup_for_hook = Arc::clone(&self_lookup_for_hook);
    let sibling_lookup_for_hook = Arc::clone(&sibling_lookup_for_hook);
    let replacement_for_hook = Arc::clone(&replacement_for_hook);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, _siblings| {
      if child.path().name() == "a" && !spawned_flag.swap(true, Ordering::SeqCst) {
        *self_lookup_for_hook.lock().unwrap() = Some(context.child("a"));
        *sibling_lookup_for_hook.lock().unwrap() = Some(context.child("b"));
        let replacement = context
          .actor_of(counting_worker_props(&pings_for_hook), "a")
          .expect("same-name successor spawns inside /user hook");
        *replacement_for_hook.lock().unwrap() = Some(replacement);
      }
    })
  });

  let a = system.actor_of_named(worker_props(), "a").expect("a starts");
  let b = system.actor_of_named(worker_props(), "b").expect("b starts");
  system.run_until_idle();

  system.stop(&a);
  system.run_until_idle();

  assert_eq!(*observed_self_lookup.lock().unwrap(), Some(None), "stopped child must be removed before hook");
  assert_eq!(*observed_sibling_lookup.lock().unwrap(), Some(Some(b)), "context.child must find remaining sibling");

  let replacement = replacement_slot.lock().unwrap().clone().expect("successor was spawned");
  assert_ne!(replacement, a, "successor must be a new actor instance");
  replacement.tell("ping", system.dead_letters());
  system.run_until_idle();
  assert_eq!(successor_pings.load(Ordering::SeqCst), 1, "successor did not process messages");
}

// R5: panicking inside `/user`'s hook while `/user` is alive publishes the 3
// expected `Error` events in order, stops remaining top-level children, and
// terminates the system.
#[test]
fn r5_panic_in_user_guardian_hook_logs_three_errors_and_shuts_down_system() {
  let mut system = system_with_guardian_strategy(|| {
    SupervisorStrategy::default_strategy().with_child_terminated(|_context, child, _siblings| {
      assert!(child.path().name() != "a", "hook boom");
    })
  });
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

  let user = guardian_ref(&system, "user");
  let a = system.actor_of_named(worker_props(), "a").expect("a starts");
  let b = system.actor_of_named(worker_props(), "b").expect("b starts");
  system.run_until_idle();

  system.stop(&a);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&a), "a did not terminate");
  assert!(system.is_actor_terminated(&b), "remaining sibling b did not stop after /user failed");
  assert!(system.is_terminated(), "system did not terminate after /user hook panicked");

  let expected = vec![
    ErrorRecord {
      source: user.path().to_string(),
      cause: HOOK_FAILED_CAUSE.to_string(),
      cause_type_id: Some(core::any::TypeId::of::<&str>()),
      message: HOOK_FAILED_MESSAGE.to_string(),
    },
    ErrorRecord {
      source: "LocalActorRefProvider".to_string(),
      cause: core::any::type_name::<&str>().to_string(),
      cause_type_id: Some(core::any::TypeId::of::<&str>()),
      message: GUARDIAN_FAILED_MESSAGE.to_string(),
    },
    ErrorRecord {
      source: user.path().to_string(),
      cause: core::any::type_name::<&str>().to_string(),
      cause_type_id: Some(core::any::TypeId::of::<&str>()),
      message: "hook boom".to_string(),
    },
  ];
  assert_eq!(sink.snapshot(), expected);
}

// R6: during system termination (`ActorSystem::terminate` or `PoisonPill` to
// `/user`), the hook still runs for each stopping child; a panic or refused
// `context.actor_of` inside the hook publishes `handleChildTerminated failed`
// without double-failing `/user`, creates no new child, and lets termination
// complete.
#[test]
fn r6_hook_runs_during_system_termination_and_failures_do_not_double_fail_guardian() {
  // (a) `ActorSystem::terminate` with panicking hook
  {
    let hook_count = Arc::new(AtomicUsize::new(0));
    let count_for_hook = Arc::clone(&hook_count);
    let mut system = system_with_guardian_strategy(move || {
      let count_for_hook = Arc::clone(&count_for_hook);
      SupervisorStrategy::default_strategy().with_child_terminated(move |_context, _child, _siblings| {
        count_for_hook.fetch_add(1, Ordering::SeqCst);
        panic!("terminating hook boom");
      })
    });
    let sink = Arc::new(ErrorSink::default());
    system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

    let user = guardian_ref(&system, "user");
    let _a = system.actor_of_named(worker_props(), "a").expect("a starts");
    let _b = system.actor_of_named(worker_props(), "b").expect("b starts");
    system.run_until_idle();

    system.terminate();
    system.run_until_idle();

    assert!(system.is_terminated(), "system did not terminate");
    assert_eq!(hook_count.load(Ordering::SeqCst), 2, "hook should run for each stopping child");
    let errors = sink.snapshot();
    assert_eq!(
      errors.iter().filter(|e| e.source == user.path().to_string() && e.message == HOOK_FAILED_MESSAGE).count(),
      2,
      "expected handleChildTerminated failed for each child: {errors:?}"
    );
    assert_eq!(
      errors.iter().filter(|e| e.message == GUARDIAN_FAILED_MESSAGE).count(),
      0,
      "guardian must not double-fail during termination: {errors:?}"
    );
  }

  // (b) `PoisonPill` to `/user` with `context.actor_of` refused during termination
  {
    let hook_count = Arc::new(AtomicUsize::new(0));
    let count_for_hook = Arc::clone(&hook_count);
    let spawn_errors = Arc::new(AtomicUsize::new(0));
    let spawn_errors_for_hook = Arc::clone(&spawn_errors);
    let mut system = system_with_guardian_strategy(move || {
      let count_for_hook = Arc::clone(&count_for_hook);
      let spawn_errors_for_hook = Arc::clone(&spawn_errors_for_hook);
      SupervisorStrategy::default_strategy().with_child_terminated(move |context, _child, _siblings| {
        count_for_hook.fetch_add(1, Ordering::SeqCst);
        if context.actor_of(worker_props(), "late").is_err() {
          spawn_errors_for_hook.fetch_add(1, Ordering::SeqCst);
        }
      })
    });
    let sink = Arc::new(ErrorSink::default());
    system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);

    let user = guardian_ref(&system, "user");
    let _a = system.actor_of_named(worker_props(), "a").expect("a starts");
    system.run_until_idle();

    user.tell(PoisonPill, system.dead_letters());
    system.run_until_idle();

    assert!(system.is_terminated(), "system did not terminate after PoisonPill to /user");
    assert_eq!(hook_count.load(Ordering::SeqCst), 1, "hook should run when /user stops via PoisonPill");
    assert_eq!(spawn_errors.load(Ordering::SeqCst), 1, "context.actor_of must be refused while /user terminates");
    let errors = sink.snapshot();
    assert_eq!(
      errors.iter().filter(|e| e.source == user.path().to_string() && e.message == HOOK_FAILED_MESSAGE).count(),
      1,
      "refused child creation during termination should publish handleChildTerminated failed: {errors:?}"
    );
    assert_eq!(
      errors.iter().filter(|e| e.message == GUARDIAN_FAILED_MESSAGE).count(),
      0,
      "guardian must not emit guardian failed during PoisonPill termination: {errors:?}"
    );
  }
}

// R7: `/user`'s `handleChildTerminated` hook must never fire for `/system`
// children or grandchildren under a top-level actor.
#[test]
fn r7_user_guardian_hook_does_not_fire_for_system_children_or_grandchildren() {
  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&calls);
  let mut system = system_with_guardian_strategy(move || {
    let captured = Arc::clone(&captured);
    SupervisorStrategy::default_strategy().with_child_terminated(move |context, child, siblings| {
      record_call(&captured, context, child, siblings);
    })
  });
  let sys_guardian = guardian_ref(&system, "system");
  let spawned = Arc::new(Mutex::new(Vec::new()));
  let parent = system
    .actor_of_named(
      Props::new({
        let spawned = Arc::clone(&spawned);
        move || ParentActor { strategy: SupervisorStrategy::default_strategy(), spawned: Arc::clone(&spawned) }
      }),
      "parent",
    )
    .expect("parent starts");
  let sys_child = system.downgrade().spawn_child(
    &sys_guardian,
    worker_props(),
    Some("sys-child"),
    SupervisorStrategy::default_strategy(),
  );
  system.run_until_idle();

  parent.tell("grandchild", system.dead_letters());
  system.run_until_idle();
  let grandchild = spawned.lock().unwrap().pop().expect("grandchild spawned");

  system.stop(&grandchild);
  system.stop(&sys_child);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&grandchild));
  assert!(system.is_actor_terminated(&sys_child));
  assert!(
    calls.lock().unwrap().is_empty(),
    "/user hook must not fire for /system children or grandchildren: {:?}",
    calls.lock().unwrap()
  );
}

// R8: non-regression for regular parents: `handleChildTerminated` fires with
// sorted remaining siblings, and a panicking hook fails the regular parent.
#[test]
fn r8_regular_parent_child_terminated_hook_non_regression() {
  // (a) Hook fires with sorted remaining siblings
  {
    let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&calls);
    let mut system = system_with_guardian_strategy(SupervisorStrategy::default_strategy);
    let dead_letters = system.dead_letters();
    let spawned = Arc::new(Mutex::new(Vec::new()));
    let parent = system
      .actor_of_named(
        Props::new({
          let spawned = Arc::clone(&spawned);
          move || ParentActor {
            strategy: SupervisorStrategy::default_strategy().with_child_terminated({
              let captured = Arc::clone(&captured);
              move |context, child, siblings| record_call(&captured, context, child, siblings)
            }),
            spawned: Arc::clone(&spawned),
          }
        }),
        "parent",
      )
      .expect("parent starts");
    system.run_until_idle();

    parent.tell("a", dead_letters.clone());
    parent.tell("b", dead_letters.clone());
    system.run_until_idle();
    let children = spawned.lock().unwrap().clone();
    assert_eq!(children.len(), 2);
    let (a, b) = (children[0].clone(), children[1].clone());

    system.stop(&a);
    system.run_until_idle();

    assert!(system.is_actor_terminated(&a));
    assert_eq!(
      calls.lock().unwrap().clone(),
      vec![HookCall { self_ref: parent, sender: dead_letters, child: a, siblings: vec![b] }]
    );
  }

  // (b) Panicking hook fails the regular parent
  {
    let mut system = system_with_guardian_strategy(SupervisorStrategy::stopping_strategy);
    let sink = Arc::new(ErrorSink::default());
    system.set_event_sink(Arc::clone(&sink) as Arc<dyn EventSink>);
    let spawned = Arc::new(Mutex::new(Vec::new()));
    let parent = system
      .actor_of_named(
        Props::new({
          let spawned = Arc::clone(&spawned);
          move || ParentActor {
            strategy: SupervisorStrategy::default_strategy().with_child_terminated(|_, _, _| {
              panic!("parent hook boom");
            }),
            spawned: Arc::clone(&spawned),
          }
        }),
        "failing-parent",
      )
      .expect("parent starts");
    system.run_until_idle();

    parent.tell("child", system.dead_letters());
    system.run_until_idle();
    let child = spawned.lock().unwrap().pop().expect("child spawned");

    system.stop(&child);
    system.run_until_idle();

    assert!(system.is_actor_terminated(&child));
    assert!(system.is_actor_terminated(&parent), "regular parent should fail and stop when its hook panics");
    let errors = sink.snapshot();
    assert!(
      errors.iter().any(|e| {
        e.source == parent.path().to_string() && e.cause == HOOK_FAILED_CAUSE && e.message == HOOK_FAILED_MESSAGE
      }),
      "expected handleChildTerminated failed error for regular parent: {errors:?}"
    );
  }
}

fn assert_overlapping_stop_senders(public_stop: bool) {
  struct HoldingChild(u8);

  impl Actor for HoldingChild {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      if let Some(depth) = self.0.checked_sub(1) {
        context.actor_of(Props::new(move || HoldingChild(depth)), "held").unwrap();
      };
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  struct FailingParent;

  impl Actor for FailingParent {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      context.actor_of(Props::new(|| HoldingChild(3)), "holds-a-open").expect("A starts its child");
      Ok(())
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      panic!("A fails");
    }
  }

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let decisions = Arc::new(Mutex::new(Vec::<ActorRef>::new()));
  let hook_log = Arc::clone(&calls);
  let decision_log = Arc::clone(&decisions);
  let mut system = system_with_guardian_strategy(move || {
    let hook_log = Arc::clone(&hook_log);
    let decision_log = Arc::clone(&decision_log);
    SupervisorStrategy::stopping_strategy()
      .with_decider(move |child, _| {
        decision_log.lock().unwrap().push(child.clone());
        Directive::Stop
      })
      .with_child_terminated(move |context, child, siblings| {
        record_call(&hook_log, context, child, siblings);
      })
  });
  let user = guardian_ref(&system, "user");
  let dead_letters = system.dead_letters();
  let a = system.actor_of_named(Props::new(|| FailingParent), "a").expect("A starts");
  let b = system.actor_of_named(worker_props(), "b").expect("B starts");
  let notifications = Arc::new(Mutex::new(Vec::new()));
  let captured = Arc::clone(&notifications);
  let observed_hooks = Arc::clone(&calls);
  let watcher = system.function_ref("notice-observer", move |sender, message| {
    if message.is::<Terminated>() {
      captured
        .lock()
        .unwrap()
        .push((sender.cloned().expect("Terminated carries the ended actor"), observed_hooks.lock().unwrap().len()));
    }
  });
  system.watch(&watcher, &a);
  system.watch(&watcher, &b);
  system.run_until_idle();

  a.tell("die", dead_letters.clone());
  assert!(system.run_one(), "A handles the failing message");
  assert!(decisions.lock().unwrap().is_empty());
  b.tell("ping", dead_letters.clone());
  assert!(system.run_one(), "the guardian decides before B receives the ping");
  assert_eq!(decisions.lock().unwrap().as_slice(), std::slice::from_ref(&a));
  assert!(!system.is_actor_terminated(&a), "A's branch is still present");
  assert!(calls.lock().unwrap().is_empty());

  let expected_sender = if public_stop {
    system.stop(&b);
    assert!(!system.is_actor_terminated(&b), "public stop queues StopChild");
    &dead_letters
  } else {
    b.tell("stop-self", dead_letters.clone());
    &a
  };
  system.run_until_idle();
  assert!(system.is_actor_terminated(&b));
  assert!(system.is_actor_terminated(&a));
  assert_eq!(decisions.lock().unwrap().as_slice(), std::slice::from_ref(&a));

  assert_eq!(*notifications.lock().unwrap(), vec![(b.clone(), 1), (a.clone(), 2)]);
  let recorded = calls.lock().unwrap();
  assert_eq!(recorded.len(), 2);
  assert_eq!(recorded[0].self_ref, user);
  assert_eq!(recorded[1].self_ref, user);
  assert_eq!(recorded[0].child, b, "B finishes first");
  assert_eq!(recorded[1].child, a, "A finishes after B");
  assert_eq!(recorded[0].siblings.as_slice(), std::slice::from_ref(&a));
  assert!(recorded[1].siblings.is_empty());
  assert_eq!(
    (&recorded[0].sender, &recorded[1].sender),
    (expected_sender, expected_sender),
    "hook senders in B, A order"
  );
}

#[test]
fn overlapping_self_stop_keeps_guardian_sender_for_both_hooks() {
  assert_overlapping_stop_senders(false);
}

#[test]
fn overlapping_public_stop_clears_guardian_sender_for_both_hooks() {
  assert_overlapping_stop_senders(true);
}

fn resumed_failure_system(calls: &HookLog) -> (ActorSystem, ActorRef, ActorRef) {
  let captured = Arc::clone(calls);
  let mut system = system_with_guardian_strategy(move || {
    let captured = Arc::clone(&captured);
    SupervisorStrategy::default_strategy()
      .with_decider(|_, _| Directive::Resume)
      .with_child_terminated(move |context, child, siblings| record_call(&captured, context, child, siblings))
  });
  let user = guardian_ref(&system, "user");
  let a = system.actor_of_named(worker_props(), "a").expect("A starts");
  system.run_until_idle();
  a.tell("die", system.dead_letters());
  system.run_until_idle();
  assert!(!system.is_actor_terminated(&a), "Resume keeps A and the guardian's failure sender");
  (system, user, a)
}

#[test]
fn identify_user_receive_clears_resumed_failure_sender() {
  use fraktor_actor_kernel::kernel::actor::{ActorIdentity, Identify};

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let dead_letters = system.dead_letters();
  let identities = Arc::new(Mutex::new(Vec::new()));
  let replies = Arc::clone(&identities);
  let probe = system.function_ref("identify-probe", move |sender, message| {
    let identity = message.downcast_ref::<ActorIdentity>().expect("/user answers Identify");
    replies
      .lock()
      .unwrap()
      .push((sender.cloned().expect("an ActorIdentity carries its sender"), identity.actor_ref().cloned()));
  });
  system.run_until_idle();

  user.tell(Identify::new(1_u64), probe);
  system.run_until_idle();
  assert_eq!(identities.lock().unwrap().as_slice(), &[(user.clone(), Some(user.clone()))]);

  a.tell("stop-self", dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: dead_letters, child: a, siblings: Vec::new() }],
    "/user completed Identify after deciding A's failure"
  );
}

#[test]
fn poison_pill_user_receive_clears_resumed_failure_sender() {
  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let dead_letters = system.dead_letters();

  user.tell(PoisonPill, dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: dead_letters, child: a, siblings: Vec::new() }],
    "/user completed PoisonPill before its children stopped"
  );
}

#[test]
fn kill_user_receive_keeps_its_sender_for_termination_hooks() {
  use fraktor_actor_kernel::kernel::actor::Kill;

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let dead_letters = system.dead_letters();

  user.tell(Kill, dead_letters.clone());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: dead_letters, child: a, siblings: Vec::new() }]
  );
}

/// What the direct-user run of scripts/guardian_delivery_traces.py records after each input.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectUserStep {
  input: String,
  child_stopped: bool,
  hook_senders: Vec<String>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectUserTraces {
  direct_user_test: Vec<DirectUserStep>,
}

#[derive(Debug)]
struct DirectUserDivergence {
  step: usize,
  actual: DirectUserStep,
  expected: DirectUserStep,
}

fn direct_user_steps(fixture: &str) -> Vec<DirectUserStep> {
  itf::from_str::<DirectUserTraces>(fixture).expect("decode the guardian delivery traces").direct_user_test
}

#[test]
fn guardian_delivery_replay_m1() {
  let steps = direct_user_steps(include_str!("guardian_delivery_traces.json"));
  replay_direct_user(&steps).unwrap_or_else(|divergence| panic!("{divergence:?}"));
}

// Negative control (#739): the direct-user run of a copy of the spec in which
// the direct Kill does not stop /user, written by
// scripts/guardian_delivery_traces.py. The real guardian must part from it at
// the first step where it departs from the spec, in the state of the spec.
#[test]
fn guardian_delivery_replay_m1_rejects_a_direct_kill_that_leaves_user_running() {
  let model = direct_user_steps(include_str!("guardian_delivery_traces.json"));
  let mutant = direct_user_steps(include_str!("guardian_delivery_no_user_stop_traces.json"));
  let step = model.iter().zip(&mutant).position(|(model, mutant)| model != mutant).expect("the mutant departs");
  let divergence = replay_direct_user(&mutant).expect_err("the guardian replays the mutant's direct-user run");
  assert_eq!((divergence.step, divergence.actual.input.as_str()), (step, "drain"));
  assert_eq!(divergence.actual, model[step], "the state of the spec");
  assert_eq!(divergence.expected, mutant[step], "the state of the mutant");
  assert_eq!(divergence.actual, DirectUserStep { child_stopped: true, ..mutant[step].clone() }, "the child stops");
}

/// Replays the direct-user run and returns the first step whose state differs.
fn replay_direct_user(steps: &[DirectUserStep]) -> Result<(), Box<DirectUserDivergence>> {
  use fraktor_actor_kernel::kernel::actor::Kill;

  let inputs: Vec<_> = steps.iter().map(|step| step.input.as_str()).collect();
  assert_eq!(inputs, ["ready", "kill_user_direct", "drain"]);

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let dead_letters = system.dead_letters();
  for (index, step) in steps.iter().enumerate() {
    match step.input.as_str() {
      | "ready" => {},
      | "kill_user_direct" => {
        user.tell(Kill, dead_letters.clone());
        assert!(system.run_one(), "the direct Kill did not enter the executor");
      },
      | "drain" => system.run_until_idle(),
      | input => panic!("unknown direct-user input {input}"),
    }
    let hook_senders = calls
      .lock()
      .unwrap()
      .iter()
      .map(|call| {
        assert_eq!((&call.self_ref, &call.child, call.siblings.as_slice()), (&user, &a, &[][..]), "{}", step.input);
        if call.sender == dead_letters {
          String::from("deadLetters")
        } else {
          call.sender.path().to_string()
        }
      })
      .collect();
    let actual =
      DirectUserStep { input: step.input.clone(), child_stopped: system.is_actor_terminated(&a), hook_senders };
    if actual != *step {
      return Err(Box::new(DirectUserDivergence { step: index, actual, expected: step.clone() }));
    }
  }
  Ok(())
}

#[test]
fn failed_identify_user_receive_keeps_its_sender_for_termination_hooks() {
  use fraktor_actor_kernel::kernel::actor::{ActorIdentity, Identify};

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let replied = Arc::new(AtomicBool::new(false));
  let observed = Arc::clone(&replied);
  let probe = system.function_ref("panicking-identify-probe", move |_, message| {
    observed.store(message.is::<ActorIdentity>(), Ordering::SeqCst);
    panic!("Identify reply failed");
  });
  system.run_until_idle();

  user.tell(Identify::new(1_u64), probe.clone());
  system.run_until_idle();
  assert!(replied.load(Ordering::SeqCst));
  assert!(system.is_actor_terminated(&a));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: probe, child: a, siblings: Vec::new() }]
  );
}

#[cfg(all(feature = "std", feature = "test-support"))]
#[test]
fn failed_identify_keeps_its_sender_when_the_child_failure_is_still_queued() {
  use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
  use fraktor_actor_kernel::kernel::actor::{ActorIdentity, Identify};
  use fraktor_actor_port::supervision::RunOutcome;

  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);
  let failed_child = Arc::new(Mutex::new(None));
  let observed = Arc::clone(&failed_child);
  let weak = system.downgrade();
  let dead_letters = system.dead_letters();
  let probe = system.function_ref("fail-during-identify-reply", move |_, message| {
    assert!(message.is::<ActorIdentity>());
    let b = weak
      .try_spawn_test_actor(None, Props::new(|| FailingStartWorker), Some("b"), ActorHandle::new())
      .expect("B is scheduled for creation");
    let outcome = weak.receive_directly(&b, Message::new("init"), dead_letters.clone());
    assert!(matches!(outcome, RunOutcome::Failed { .. }));
    *observed.lock().unwrap() = Some(b);
    panic!("Identify reply failed after B failed to start");
  });
  system.run_until_idle();

  user.tell(Identify::new(1_u64), probe.clone());
  system.run_until_idle();
  let b = failed_child.lock().unwrap().take().expect("B failed during the reply");
  assert!(system.is_actor_terminated(&a));
  assert!(system.is_actor_terminated(&b));
  let recorded = calls.lock().unwrap();
  let a_hook = recorded.iter().find(|call| call.child == a).expect("A's termination hook ran");
  assert_eq!(a_hook.sender, probe);
}

#[test]
fn resumed_failure_sender_stays_without_a_user_receive() {
  let calls: HookLog = Arc::new(Mutex::new(Vec::new()));
  let (mut system, user, a) = resumed_failure_system(&calls);

  a.tell("stop-self", system.dead_letters());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&a));
  assert_eq!(
    calls.lock().unwrap().as_slice(),
    &[HookCall { self_ref: user, sender: a.clone(), child: a, siblings: Vec::new() }]
  );
}
