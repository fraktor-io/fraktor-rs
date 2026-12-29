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

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::env;
use std::future::pending;
use std::io::{self, Write};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{spawn_system, std_dispatcher_prerequisites};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  Dispatchers, DEFAULT_BLOCKING_IO_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_kernel::kernel::pattern::calculate_delay;
use fraktor_actor_port::sync::LockFactory;
use tokio::runtime::Builder;
use tokio::sync::{mpsc, oneshot};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use tokio::task::yield_now;
use tokio::time;
use tokio::time::timeout;

const JITTER_CHILD: &str = "FRAKTOR_TEST_TOKIO_JITTER_CHILD";

const RECEIVE_LIMIT: Duration = Duration::from_secs(1);
const SHUTDOWN_LIMIT: Duration = Duration::from_secs(5);

// A factor below 1 must not shrink a wait under the scheduler tick or the
// shutdown work, or the wait expires before what it waits for can happen.
fn upper_bound(limit: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(limit).max(limit)
}

#[test]
fn spawned_system_seeds_retry_jitter_per_process() {
  if env::var_os(JITTER_CHILD).is_none() {
    assert_ne!(retry_delays_from_child(), retry_delays_from_child(), "fresh processes must have different jitter");
    return;
  }

  let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
  let (running, delays) = spawn_system(runtime.handle(), "TokioJitter", ActorSystemSetup::empty(), |_| {
    [0, 1, 2, 3].map(|count| calculate_delay(count, Duration::from_secs(1), Duration::from_secs(10), 1.0))
  });
  runtime.block_on(async {
    timeout(upper_bound(SHUTDOWN_LIMIT), running.shutdown())
      .await
      .expect("shutdown completes")
      .expect("the driver joins");
  });
  writeln!(io::stdout(), "\nretry-delays={delays:?}").expect("report the retry delays to the parent");
}

fn retry_delays_from_child() -> String {
  let child = Command::new(env::current_exe().expect("the test executable has a path"))
    .args(["--exact", "spawned_system::spawned_system_seeds_retry_jitter_per_process", "--nocapture"])
    .env(JITTER_CHILD, "1")
    .output()
    .expect("run the test in a fresh process");
  let stdout = String::from_utf8_lossy(&child.stdout);
  let stderr = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "child process failed ({}):\n{stdout}\n{stderr}", child.status);
  stdout
    .lines()
    .find_map(|line| line.strip_prefix("retry-delays="))
    .expect("the child reports its retry delays")
    .to_owned()
}

struct Echo(mpsc::UnboundedSender<u32>);

impl Actor for Echo {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<u32>() {
      self.0.send(*value).expect("the receiver is listening");
    };
    Ok(())
  }
}

#[test]
fn an_idle_system_wakes_for_mail_and_for_a_new_timer() {
  // The clock is not paused: the scheduler's own thread steps the wheel (#3044),
  // and a paused runtime would jump to the limits below without waiting for it.
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (output, mut delivered) = mpsc::unbounded_channel();
  let (running, (actor, sender, scheduler, executor)) =
    spawn_system(runtime.handle(), "TokioWork", ActorSystemSetup::empty(), |system| {
      let actor = system.actor_of(Props::new(move || Echo(output.clone())));
      (actor, system.dead_letters(), system.scheduler(), system.default_task_executor())
    });

  runtime.block_on(async {
    yield_now().await;
    actor.tell(1_u32, sender.clone());
    assert_eq!(tokio::time::timeout(upper_bound(RECEIVE_LIMIT), delivered.recv()).await.unwrap(), Some(1));
    yield_now().await;

    let delay = TestTimeFactor::from_env().dilated(Duration::from_millis(40));
    let since = time::Instant::now();
    scheduler
      .schedule_once_message(delay, actor, Message::new(2_u32), sender, executor)
      .expect("the wheel accepts the timer");
    assert_eq!(tokio::time::timeout(upper_bound(RECEIVE_LIMIT), delivered.recv()).await.unwrap(), Some(2));
    assert!(since.elapsed() >= delay);
    running.shutdown().await.expect("the driver joins");
  });
}

struct Hook {
  system_guardian: ActorRef,
  registered: mpsc::UnboundedSender<()>,
  notified: mpsc::UnboundedSender<()>,
}

impl Actor for Hook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    self.registered.send(()).expect("the test waits for the registration");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.notified.send(()).expect("a task is waiting to answer");
    } else if message == "release" {
      context.tell(&self.system_guardian, TerminationHookDone);
    };
    Ok(())
  }
}

#[test]
fn shutdown_waits_for_a_hook_that_answers_from_another_task() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (registered, mut registration) = mpsc::unbounded_channel();
  let (notified, mut notice) = mpsc::unbounded_channel();
  let (running, (hook, sender)) =
    spawn_system(runtime.handle(), "TokioShutdown", ActorSystemSetup::empty(), |system| {
      let sender = system.dead_letters();
      let system_guardian = system.resolve_actor_ref(&sender.path().parent().with_child("system"));
      let hook = system
        .system_actor_of(
          Props::new(move || Hook {
            system_guardian: system_guardian.clone(),
            registered: registered.clone(),
            notified: notified.clone(),
          }),
          "hook",
        )
        .expect("the running system takes the hook");
      (hook, sender)
    });
  let terminated = running.when_terminated();

  runtime.block_on(async {
    timeout(upper_bound(SHUTDOWN_LIMIT), registration.recv())
      .await
      .expect("the system guardian starts the hook")
      .expect("the hook holds the sender");
    let answer = tokio::spawn(async move {
      notice.recv().await.expect("the hook receives its notice");
      hook.tell("release", sender);
    });
    timeout(upper_bound(SHUTDOWN_LIMIT), running.shutdown())
      .await
      .expect("the driver delivers the answer")
      .expect("the driver joins");
    answer.await.expect("the hook answered");
    assert!(terminated.is_completed());
  });
}

const GATE_LIMIT: Duration = Duration::from_secs(5);

/// Blocks its thread until the gate opens. Only `GateKeeper`, on the runtime
/// worker, opens it, and only after the step has started.
struct GatedStep {
  started: mpsc::UnboundedSender<()>,
  gate: Mutex<Receiver<()>>,
  ended: mpsc::UnboundedSender<bool>,
}

impl GatedStep {
  fn new() -> (Arc<Self>, GateKeeper) {
    let (started, start) = mpsc::unbounded_channel();
    let (opener, gate) = channel();
    let (ended, end) = mpsc::unbounded_channel();
    let step = Arc::new(Self { started, gate: Mutex::new(gate), ended });
    (Arc::clone(&step), GateKeeper { step, start, opener, end })
  }

  fn run(&self) {
    self.started.send(()).expect("the gate keeper waits for the start");
    let opened = self.gate.lock().expect("one step at a time").recv_timeout(upper_bound(GATE_LIMIT)).is_ok();
    self.ended.send(opened).expect("the gate keeper waits for the end");
  }
}

struct GateKeeper {
  // Keeps the gate alive when the system has already dropped the step.
  step: Arc<GatedStep>,
  start: mpsc::UnboundedReceiver<()>,
  opener: Sender<()>,
  end: mpsc::UnboundedReceiver<bool>,
}

impl GateKeeper {
  /// Triggers the step and reports whether the worker ran another task while
  /// the step was blocked.
  async fn worker_runs_during_step(self, trigger: impl FnOnce() + Send + 'static) -> bool {
    let Self { step, mut start, opener, mut end } = self;
    let keeper = tokio::spawn(async move {
      trigger();
      start.recv().await.expect("the step holds the sender");
      opener.send(()).expect("the step holds the gate");
    });
    let opened = timeout(upper_bound(GATE_LIMIT) * 2, end.recv())
      .await
      .expect("the step starts and ends within the limit")
      .expect("the step holds the sender");
    keeper.await.expect("the gate keeper finishes");
    drop(step);
    opened
  }
}

struct BlockingActor(Arc<GatedStep>);

impl Actor for BlockingActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.run();
    Ok(())
  }
}

#[test]
fn blocking_actor_steps_leave_the_runtime_worker_free() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (step, keeper) = GatedStep::new();
  let (running, (actor, sender)) =
    spawn_system(runtime.handle(), "BlockingActor", ActorSystemSetup::empty(), |system| {
      (system.actor_of(Props::new(move || BlockingActor(Arc::clone(&step)))), system.dead_letters())
    });

  runtime.block_on(async {
    let free = keeper.worker_runs_during_step(move || actor.tell((), sender)).await;
    running.shutdown().await.expect("the driver joins");
    assert!(free, "the runtime worker ran no other task while the actor step was blocked");
  });
}

#[test]
fn blocking_scheduler_callbacks_leave_the_runtime_worker_free() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (step, keeper) = GatedStep::new();
  let (running, (scheduler, executor)) =
    spawn_system(runtime.handle(), "BlockingScheduler", ActorSystemSetup::empty(), |system| {
      (system.scheduler(), system.default_task_executor())
    });
  let callback = FnSchedulerTask::new(move || step.run());

  runtime.block_on(async {
    let schedule = move || {
      scheduler
        .schedule_once(Duration::from_millis(30), Arc::new(callback), executor)
        .expect("the wheel accepts the timer");
    };
    let free = keeper.worker_runs_during_step(schedule).await;
    running.shutdown().await.expect("the driver joins");
    assert!(free, "the runtime worker ran no other task while the scheduler callback was blocked");
  });
}

const FATAL_EXIT_CHILD: &str = "FRAKTOR_TEST_TOKIO_FATAL_EXIT_CHILD";
const FAILING_MAILBOX: &str = "tokio-fatal-dequeue";

struct ReportingActor(mpsc::UnboundedSender<(u32, String)>);

impl Actor for ReportingActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(value) = message.downcast_ref::<u32>() {
      let name = thread::current().name().unwrap_or_default().to_string();
      self.0.send((*value, name)).expect("the test receives the reply");
    };
    Ok(())
  }
}

#[test]
fn builtin_dispatchers_run_tasks_on_a_tokio_backed_system() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
  let (output, mut delivered) = mpsc::unbounded_channel();
  let setup =
    ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(Dispatchers::with_defaults());
  let (running, (internal_actor, blocking_actor, sender)) =
    spawn_system(runtime.handle(), "TokioBuiltinDispatchers", setup, move |system| {
      let internal_actor = system.actor_of(
        Props::new({
          let output = output.clone();
          move || ReportingActor(output.clone())
        })
        .with_dispatcher(INTERNAL_DISPATCHER_ID),
      );
      let blocking_actor = system.actor_of(
        Props::new(move || ReportingActor(output.clone())).with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID),
      );
      (internal_actor, blocking_actor, system.dead_letters())
    });

  runtime.block_on(async {
    internal_actor.tell(1_u32, sender.clone());
    blocking_actor.tell(2_u32, sender);
    let mut replies = Vec::new();
    for _ in 0..2 {
      replies.push(
        timeout(upper_bound(RECEIVE_LIMIT), delivered.recv())
          .await
          .expect("the dispatcher task completes within the limit")
          .expect("the actor replies"),
      );
    }
    let internal_thread = replies
      .iter()
      .find(|(value, _)| *value == 1)
      .map(|(_, name)| name.as_str())
      .expect("the internal dispatcher actor replies");
    assert!(
      internal_thread.starts_with(&format!("TokioBuiltinDispatchers-{INTERNAL_DISPATCHER_ID}-")),
      "unexpected internal dispatcher thread: {internal_thread:?}"
    );
    let blocking_thread = replies
      .iter()
      .find(|(value, _)| *value == 2)
      .map(|(_, name)| name.as_str())
      .expect("the blocking dispatcher actor replies");
    assert!(
      blocking_thread.starts_with(&format!("TokioBuiltinDispatchers-{DEFAULT_BLOCKING_IO_DISPATCHER_ID}-")),
      "unexpected blocking dispatcher thread: {blocking_thread:?}"
    );
    running.shutdown().await.expect("the driver joins");
  });
}

#[test]
fn shutdown_completes_two_termination_observers() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
  let (running, (system_observer, first_callback, second_callback)) =
    spawn_system(runtime.handle(), "TokioObservers", ActorSystemSetup::empty(), |system| {
      let system_observer = system.when_terminated();
      let (first_tx, first_rx) = oneshot::channel();
      let (second_tx, second_rx) = oneshot::channel();
      system
        .register_on_termination(move || {
          first_tx.send(()).expect("the test receives the first callback");
        })
        .expect("a live system accepts the first termination callback");
      system
        .register_on_termination(move || {
          second_tx.send(()).expect("the test receives the second callback");
        })
        .expect("a live system accepts the second termination callback");
      (system_observer, first_rx, second_rx)
    });
  let handle_observer = running.when_terminated();
  let system_probe = system_observer.clone();
  let handle_probe = handle_observer.clone();
  let limit = upper_bound(SHUTDOWN_LIMIT);

  runtime.block_on(async {
    timeout(limit, running.shutdown()).await.expect("shutdown completes within the limit").expect("the driver joins");
    timeout(limit, system_observer).await.expect("the system observer completes");
    timeout(limit, handle_observer).await.expect("the handle observer completes");
    first_callback.await.expect("the first callback receives the send");
    second_callback.await.expect("the second callback receives the send");
  });
  assert!(system_probe.is_completed(), "the system observer completes after shutdown");
  assert!(handle_probe.is_completed(), "the handle observer completes after shutdown");
}

struct CountsItsStop(Arc<AtomicUsize>);

impl Actor for CountsItsStop {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }
}

#[test]
fn shutdown_answers_with_the_end_of_the_root_guardian_once_every_actor_has_stopped() {
  for (actors, asked_before) in [(0, false), (1, false), (4, false), (4, true)] {
    let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
    let stopped = Arc::new(AtomicUsize::new(0));
    let (running, terminated) = spawn_system(runtime.handle(), "TokioEnd", ActorSystemSetup::empty(), |system| {
      for _ in 0..actors {
        let stopped = Arc::clone(&stopped);
        system.actor_of(Props::new(move || CountsItsStop(Arc::clone(&stopped))));
      }
      system.run_until_idle();
      if asked_before {
        system.terminate();
      }
      system.when_terminated()
    });

    let end = runtime
      .block_on(async { timeout(upper_bound(SHUTDOWN_LIMIT), running.shutdown()).await })
      .expect("shutdown completes within the limit")
      .expect("the driver joins");

    let case = format!("{actors} actors, termination asked for before: {asked_before}");
    assert_eq!(end.target().path().to_string(), "fraktor://TokioEnd/", "{case}");
    assert_eq!(terminated.result(), Some(end), "{case}");
    assert_eq!(stopped.load(Ordering::Acquire), actors, "{case}");
  }
}

struct FailingDequeueQueue {
  inner: UnboundedQueue,
}

impl MessageQueue for FailingDequeueQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.inner.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    panic!("the mailbox queue fails while delivering");
  }

  fn has_messages(&self) -> bool {
    self.inner.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.inner.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.inner.drain()
  }
}

struct FailingDequeueFactory;

impl MessageQueueFactory for FailingDequeueFactory {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(FailingDequeueQueue { inner: UnboundedQueue::new(locks) })
  }
}

struct SilentActor;

impl Actor for SilentActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn run_fatal_exit_child() {
  let runtime = Builder::new_current_thread().enable_time().build().expect("build Tokio runtime");
  let mut settings = DispatchSettings::new();
  settings.set_mailbox_kind(
    FAILING_MAILBOX,
    MailboxKind::Custom(Arc::new(FailingDequeueFactory), MailboxSemantics::Unbounded),
  );
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let (_running, (actor, sender)) = spawn_system(runtime.handle(), "TokioFatalExit", setup, |system| {
    let actor = system.actor_of(Props::new(|| SilentActor).with_mailbox(FAILING_MAILBOX));
    (actor, system.dead_letters())
  });

  runtime.block_on(async move {
    actor.tell("deliver", sender);
    let limit = upper_bound(SHUTDOWN_LIMIT);
    let waited = timeout(limit, pending::<()>()).await;
    panic!("the fatal delivery did not exit the process within {limit:?}: {waited:?}");
  });
}

#[test]
fn fatal_exit_is_reported_by_an_isolated_child_process() {
  if env::var_os(FATAL_EXIT_CHILD).is_some() {
    run_fatal_exit_child();
    return;
  }
  let child = Command::new(env::current_exe().expect("the test executable has a path"))
    .args(["--exact", "spawned_system::fatal_exit_is_reported_by_an_isolated_child_process", "--nocapture"])
    .env(FATAL_EXIT_CHILD, "1")
    .output()
    .expect("run the fatal exit in a fresh process");
  let stderr = String::from_utf8_lossy(&child.stderr);
  let expected = if cfg!(windows) { -1 } else { 255 };
  assert_eq!(child.status.code(), Some(expected), "unexpected fatal exit status\nchild stderr:\n{stderr}");
  assert!(
    stderr.contains("fraktor: exiting the process after a fatal actor system failure"),
    "fatal exit diagnostic missing from child stderr:\n{stderr}"
  );
}
