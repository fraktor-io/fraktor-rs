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

//! Verifies `TestActorRef` behavior when given a supervisor that is not an
//! actor (`TestActorRef.scala:49-53`, `ActorRef.scala:875-883`, #2623).

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::ActorCreationError,
    logging::{Error as LogError, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_actor_ref::TestActorRef};

struct CountingFailActor {
  seen: Arc<AtomicUsize>,
}

impl Actor for CountingFailActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"fail") {
      return Err(ActorError::message("boom"));
    }
    self.seen.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn non_actor_supervisor_logs_error_ignores_failure_and_notifies_function_ref_on_stop() {
  let mut spec = FraktorSpec::new("TestActorRefNonActorSupervisor");
  let errors: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let errors_writer = Arc::clone(&errors);
  let log_watcher = spec.system_mut().function_ref("error-log-watcher", move |_: Option<&ActorRef>, msg: Message| {
    if let Some(err) = msg.downcast_ref::<LogError>() {
      if let Some(text) = err.message() {
        errors_writer.lock().expect("errors lock").push(text.to_string());
      }
    }
  });
  assert!(spec.system().event_stream().subscribe(Some(log_watcher), EventClass::of::<LogError>()));

  let terminated: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let terminated_writer = Arc::clone(&terminated);
  let func_supervisor =
    spec.system_mut().function_ref("non-actor-supervisor", move |_: Option<&ActorRef>, msg: Message| {
      if let Some(t) = msg.downcast_ref::<Terminated>() {
        terminated_writer.lock().expect("terminated lock").push(t.target().clone());
      }
    });

  let seen = Arc::new(AtomicUsize::new(0));
  let seen_for_actor = Arc::clone(&seen);
  let child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::new(move || CountingFailActor { seen: Arc::clone(&seen_for_actor) }),
    &func_supervisor,
    "child",
  )
  .expect("TestActorRef starts below a non-actor supervisor");

  assert_eq!(child.actor_ref().path(), func_supervisor.path().with_child("child"));
  assert!(
    errors
      .lock()
      .expect("errors lock")
      .iter()
      .any(|text| text.contains("trying to attach child child to unknown type of supervisor")
        && text.contains("this is not going to end well")),
    "expected Pekko error log, got: {:?}",
    *errors.lock().expect("errors lock")
  );

  child.tell("ok", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert_eq!(seen.load(Ordering::SeqCst), 1);

  child.tell("fail", spec.test_actor());
  child.tell("after-fail", spec.test_actor());
  spec.system_mut().run_until_idle();
  assert!(!child.is_terminated(), "non-actor supervisor does not stop the failed child");
  assert_eq!(seen.load(Ordering::SeqCst), 1, "failed child stays suspended and processes no further messages");

  let child_ref = child.actor_ref();
  spec.system_mut().stop(&child_ref);
  spec.system_mut().run_until_idle();
  assert!(child.is_terminated());
  assert_eq!(*terminated.lock().expect("terminated lock"), vec![child_ref]);

  let dead_letters = spec.system().dead_letters();
  let dl_child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::empty(),
    &dead_letters,
    "under-dead-letters",
  )
  .expect("TestActorRef starts below dead_letters");
  assert_eq!(dl_child.actor_ref().path(), dead_letters.path().with_child("under-dead-letters"));
  spec.system_mut().stop(&dl_child.actor_ref());

  let ended = TestActorRef::from_props(spec.system_mut(), Props::empty());
  let ended_ref = ended.actor_ref();
  spec.system_mut().stop(&ended_ref);
  spec.system_mut().run_until_idle();
  let refused =
    TestActorRef::from_props_with_supervisor_and_name(spec.system_mut(), Props::empty(), &ended_ref, "after-end");
  assert!(refused.is_err(), "an ended actor must still be refused as a supervisor");

  spec.terminate();
}

struct SpawningParent {
  child_slot: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for SpawningParent {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let grandchild =
      ctx.actor_of(Props::empty(), "grandchild").expect("spawn grandchild under unparented TestActorRef");
    *self.child_slot.lock().expect("child slot lock") = Some(grandchild);
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn unparented_test_actor_and_descendants_clean_up_on_system_terminate_without_stall_or_leak() {
  let mut spec = FraktorSpec::new("TestActorRefNonActorShutdown");
  let func_supervisor = spec.system_mut().function_ref("fn-supervisor", |_: Option<&ActorRef>, _: Message| {});
  let dead_letters = spec.system().dead_letters();

  let fn_grandchild_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));
  let dl_grandchild_slot: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  let fn_child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::new({
      let slot = Arc::clone(&fn_grandchild_slot);
      move || SpawningParent { child_slot: Arc::clone(&slot) }
    }),
    &func_supervisor,
    "unstopped-under-fn",
  )
  .expect("start under FunctionRef");

  let dl_child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::new({
      let slot = Arc::clone(&dl_grandchild_slot);
      move || SpawningParent { child_slot: Arc::clone(&slot) }
    }),
    &dead_letters,
    "unstopped-under-dead-letters",
  )
  .expect("start under dead_letters");

  spec.system_mut().run_until_idle();

  let weak_fn_child = fn_child.actor_ref().downgrade();
  let weak_dl_child = dl_child.actor_ref().downgrade();
  let weak_fn_grandchild = fn_grandchild_slot.lock().expect("slot").take().expect("fn grandchild").downgrade();
  let weak_dl_grandchild = dl_grandchild_slot.lock().expect("slot").take().expect("dl grandchild").downgrade();

  // Leave both unparented TestActorRefs and their grandchildren running across
  // graceful system termination: terminate() must not stall and stop_all must
  // tear down every mailbox without leaking Arc cycles.
  drop(fn_child);
  drop(dl_child);
  drop(func_supervisor);
  drop(dead_letters);
  spec.terminate();

  assert!(weak_fn_child.upgrade().is_none(), "unparented TestActorRef under FunctionRef must not leak");
  assert!(weak_dl_child.upgrade().is_none(), "unparented TestActorRef under dead_letters must not leak");
  assert!(weak_fn_grandchild.upgrade().is_none(), "grandchild under FunctionRef TestActorRef must not leak");
  assert!(weak_dl_grandchild.upgrade().is_none(), "grandchild under dead_letters TestActorRef must not leak");
}

#[test]
fn function_ref_supervisor_that_also_watches_child_receives_terminated_once() {
  let mut spec = FraktorSpec::new("TestActorRefWatchedFnSupervisor");
  let owner = spec.system_mut().actor_of(Props::empty());
  spec.system_mut().run_until_idle();

  let terminated: Arc<Mutex<Vec<ActorRef>>> = Arc::new(Mutex::new(Vec::new()));
  let terminated_writer = Arc::clone(&terminated);
  let func_ref = spec
    .system()
    .downgrade()
    .try_add_function_ref(&owner, "watched-fn-supervisor", move |_: Option<&ActorRef>, msg: Message| {
      if let Some(t) = msg.downcast_ref::<Terminated>() {
        terminated_writer.lock().expect("terminated lock").push(t.target().clone());
      }
    })
    .expect("register function ref under live owner");
  let supervisor_ref = func_ref.as_actor_ref();

  let child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::empty(),
    &supervisor_ref,
    "watched-child",
  )
  .expect("start child under FunctionRef");
  let child_ref = child.actor_ref();
  spec.system_mut().function_ref_watch(&func_ref, &child_ref);
  spec.system_mut().run_until_idle();

  spec.system_mut().stop(&child_ref);
  spec.system_mut().run_until_idle();

  assert_eq!(
    *terminated.lock().expect("terminated lock"),
    vec![child_ref],
    "FunctionRef supervisor that also watches its TestActorRef child must receive Terminated exactly once"
  );

  spec.terminate();
}

struct ParentEchoActor {
  from_grandchild: Arc<Mutex<Vec<String>>>,
  grandchild_parent_seen: Arc<Mutex<Option<ActorRef>>>,
}

struct GrandchildPinger {
  parent_seen: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for GrandchildPinger {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let parent = ctx.parent();
    *self.parent_seen.lock().expect("parent_seen lock") = Some(parent.clone());
    parent.tell("hello-parent", ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

impl Actor for ParentEchoActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let parent_seen = Arc::clone(&self.grandchild_parent_seen);
    let _grandchild = ctx
      .actor_of(Props::new(move || GrandchildPinger { parent_seen: Arc::clone(&parent_seen) }), "grandchild")
      .expect("spawn grandchild under unparented TestActorRef");
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&str>() {
      self.from_grandchild.lock().expect("from_grandchild lock").push((*text).to_string());
    }
    Ok(())
  }
}

#[test]
fn grandchild_of_unparented_test_actor_sees_live_parent_and_can_send_to_it() {
  let mut spec = FraktorSpec::new("TestActorRefGrandchildParent");
  let func_supervisor = spec.system_mut().function_ref("fn-supervisor", |_: Option<&ActorRef>, _: Message| {});
  let from_grandchild: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
  let grandchild_parent_seen: Arc<Mutex<Option<ActorRef>>> = Arc::new(Mutex::new(None));

  let child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::new({
      let from_grandchild = Arc::clone(&from_grandchild);
      let grandchild_parent_seen = Arc::clone(&grandchild_parent_seen);
      move || ParentEchoActor {
        from_grandchild: Arc::clone(&from_grandchild),
        grandchild_parent_seen: Arc::clone(&grandchild_parent_seen),
      }
    }),
    &func_supervisor,
    "parent-actor",
  )
  .expect("start unparented TestActorRef");
  spec.system_mut().run_until_idle();

  assert_eq!(
    grandchild_parent_seen.lock().expect("parent_seen lock").as_ref(),
    Some(&child.actor_ref()),
    "grandchild ActorContext::parent() must return the live unparented TestActorRef, not deadLetters"
  );
  assert_eq!(
    *from_grandchild.lock().expect("from_grandchild lock"),
    vec!["hello-parent"],
    "message sent by grandchild to ctx.parent() must reach the unparented TestActorRef"
  );

  spec.terminate();
}

#[test]
fn panicking_function_ref_supervisor_receives_terminated_once() {
  let mut spec = FraktorSpec::new("TestActorRefPanickingFnSupervisor");
  let calls = Arc::new(AtomicUsize::new(0));
  let calls_for_handler = Arc::clone(&calls);
  let func_supervisor =
    spec.system_mut().function_ref("panicking-fn-supervisor", move |_: Option<&ActorRef>, msg: Message| {
      if msg.downcast_ref::<Terminated>().is_some() {
        let count = calls_for_handler.fetch_add(1, Ordering::SeqCst);
        assert!(count != 0, "supervisor failed on first Terminated");
      }
    });

  let child = TestActorRef::from_props_with_supervisor_and_name(
    spec.system_mut(),
    Props::empty(),
    &func_supervisor,
    "panic-on-notify",
  )
  .expect("start child under panicking FunctionRef");
  let child_ref = child.actor_ref();

  spec.system_mut().stop(&child_ref);
  spec.system_mut().run_until_idle();

  assert!(child.is_terminated());
  assert_eq!(
    calls.load(Ordering::SeqCst),
    1,
    "a FunctionRef supervisor that panics on Terminated must not be notified a second time during cleanup"
  );

  spec.terminate();
}

#[derive(Clone, Default)]
struct RejectingFactory {
  reject: Arc<AtomicBool>,
}

struct RejectingExec {
  underlying: Box<dyn DispatcherExecutor>,
  reject: Arc<AtomicBool>,
}

impl DispatcherExecutor for RejectingExec {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.reject.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    self.underlying.execute(task)
  }

  fn shutdown(&self) {
    self.underlying.shutdown();
  }
}

impl DispatcherExecutorFactory for RejectingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let pool = ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).expect("non-zero"));
    Box::new(RejectingExec { underlying: pool.create(name), reject: Arc::clone(&self.reject) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

#[test]
fn rejected_unparented_test_actor_start_releases_node_and_mailbox() {
  let factory = RejectingFactory { reject: Arc::new(AtomicBool::new(true)) };
  let dispatchers = Dispatchers::default().with_executor("rejecting", Arc::new(factory), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("RejectedUnparentedTestActor", Arc::new(ChannelBoundary::new()), setup);
  let func_supervisor = system.function_ref("fn-supervisor", |_: Option<&ActorRef>, _: Message| {});

  let dropped = Arc::new(AtomicBool::new(false));
  struct DropFlag(Arc<AtomicBool>);
  impl Drop for DropFlag {
    fn drop(&mut self) {
      self.0.store(true, Ordering::SeqCst);
    }
  }
  struct GuardedActor;
  impl Actor for GuardedActor {
    fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let dropped_flag = DropFlag(Arc::clone(&dropped));
  let props = Props::new(move || {
    let _captured = &dropped_flag;
    GuardedActor
  })
  .with_dispatcher("rejecting");
  let err = match TestActorRef::from_props_with_supervisor_and_name(&mut system, props, &func_supervisor, "rejected") {
    | Ok(_) => panic!("rejecting dispatcher must return Err"),
    | Err(err) => err,
  };
  assert!(matches!(err, ActorCreationError::RejectedExecution(_)), "expected RejectedExecution error, got {err:?}");

  // Even BEFORE system.terminate(), the rejected actor's cell and props must
  // have been dropped cleanly (mailbox closed, no Mailbox <-> ActorCell cycle).
  assert!(
    dropped.load(Ordering::SeqCst),
    "rejected unparented TestActorRef must close its mailbox and drop its pending cell before system termination"
  );

  system.terminate();
}
