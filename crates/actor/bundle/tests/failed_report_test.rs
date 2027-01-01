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

//! Where the panic of a log handler goes that `reportFailure` calls, on real threads.
//!
//! `MessageDispatcher.reportFailure` publishes the failure and catches nothing
//! (`AbstractDispatcher.scala:91-102,220-224`). A throw of the handler ends the task that
//! reports, whose `TaskInvocation.run` publishes it (`AbstractDispatcher.scala:58-64`), and a
//! second throw ends the thread, which the system logs (`ActorSystem.scala:875-880`). The expected
//! events are the ones that the published `pekko-actor_2.13` 2.0.0 logged in the same situations.

use std::num::NonZeroUsize;
use std::panic::panic_any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Sender};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::execution_context::SerializedSuspendableExecutionContext;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::thread::ThreadNumbers;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const REFUSED: &str = "the executor refused the task";

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

fn wait_until(mut holds: impl FnMut() -> bool) -> bool {
  let deadline = Instant::now() + limit();
  while !holds() {
    if Instant::now() > deadline {
      return false;
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  true
}

/// Records each error as `<source>: <text>`, and then panics for the ones that the test names.
struct FailingLog {
  errors: Mutex<Vec<String>>,
  fails: fn(&str) -> bool,
}

impl FailingLog {
  fn errors(&self) -> Vec<String> {
    self.errors.lock().unwrap().clone()
  }

  fn has(&self, text: &str) -> bool {
    self.errors().iter().any(|error| error.contains(text))
  }
}

impl FailingLog {
  fn publish(&self, event: &Error) {
    let source = event.log_source().rsplit('.').next().unwrap_or_default();
    let text = event.message().unwrap_or_default();
    let error = if text.starts_with("Uncaught error from thread") {
      format!("{source}: uncaught: {}", event.cause_message().unwrap_or_default())
    } else {
      format!("{source}: {text}")
    };
    self.errors.lock().unwrap().push(error.clone());
    if (self.fails)(&error) {
      panic_any(format!("handler failed at <{text}>"));
    }
  }
}

/// A pool of two threads that refuses the next tasks, as many as the test says.
#[derive(Clone)]
struct Refusing(Arc<AtomicUsize>, Arc<dyn DispatcherExecutorFactory>);

impl Refusing {
  fn nothing() -> Self {
    let threads = NonZeroUsize::new(2).expect("two threads");
    Self(Arc::default(), Arc::new(ThreadPoolExecutorFactory::new(threads)))
  }
}

struct RefusingPool {
  pool: Box<dyn DispatcherExecutor>,
  refusals: Refusing,
}

impl DispatcherExecutor for RefusingPool {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let refusals = &self.refusals.0;
    if refusals.try_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(task).into());
    }
    self.pool.execute(task)
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

impl DispatcherExecutorFactory for Refusing {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(RefusingPool { pool: self.1.create(name), refusals: self.clone() })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }

  fn numbered_by(&self, numbers: Box<dyn ThreadNumbers>) -> Option<Box<dyn DispatcherExecutorFactory>> {
    let pool = self.1.numbered_by(numbers)?;
    Some(Box::new(Self(Arc::clone(&self.0), Arc::from(pool))))
  }
}

fn system(name: &str, fails: fn(&str) -> bool) -> (ActorSystem, Arc<FailingLog>, Refusing) {
  let refusing = Refusing::nothing();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(refusing.clone()), Throughput::new(5));
  // A logger or dead letter listener that is still starting would take the refusals of the test.
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let log = Arc::new(FailingLog { errors: Mutex::default(), fails });
  let handler = {
    let log = Arc::clone(&log);
    system.function_ref("handler", move |_, message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        log.publish(error);
      }
    })
  };
  assert!(system.event_stream().subscribe(Some(handler), EventClass::of::<Error>()), "the subscription is new");
  (system, log, refusing)
}

/// The report of the task fails, which ends the sweep as a failed task, and the report of that fails
/// too, which ends the thread. The next sweep runs the task behind it on another thread.
#[test]
fn a_report_that_panics_ends_its_sweep_as_a_failed_task() {
  let (system, log, _) = system("FailedTaskReport", |_| true);
  let serialized = SerializedSuspendableExecutionContext::new(NonZeroUsize::MAX, system.execution_context());
  serialized.suspend();
  let (sender, threads) = channel();
  let failing = sender.clone();
  serialized
    .execute(Box::new(move || {
      failing.send(thread::current().id()).expect("the test waits");
      panic_any("task failed");
    }))
    .expect("a suspended context submits nothing");
  serialized
    .execute(Box::new(move || sender.send(thread::current().id()).expect("the test waits")))
    .expect("a suspended context submits nothing");
  serialized.resume().expect("the dispatcher takes the sweep");

  let [failed, next] = [(); 2].map(|()| threads.recv_timeout(limit()).expect("both tasks run"));
  assert!(wait_until(|| serialized.to_string() == "Off" && log.has("uncaught")), "{:?}", log.errors());
  assert_eq!(
    log.errors(),
    [
      "Dispatcher: task failed",
      "TaskInvocation: handler failed at <task failed>",
      "ActorSystemImpl(FailedTaskReport): uncaught: handler failed at <handler failed at <task failed>>",
    ]
  );
  assert_ne!(failed, next, "the sweep that failed took its thread with it");
}

/// The refusal of the next sweep leaves `run`, and `TaskInvocation.run` publishes it. What the handler
/// throws then ends the thread: nobody publishes it as the failure of the task once more.
#[test]
fn a_report_that_panics_for_a_refused_sweep_ends_the_thread() {
  let (system, log, refusing) = system("RefusedSweepReport", |error| error.starts_with("TaskInvocation"));
  let (sender, threads) = channel();
  let after = sender.clone();
  let (resumed, handed_over) = channel();
  let serialized = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, system.execution_context());
  serialized.suspend();
  serialized
    .execute(Box::new(move || {
      // A sweep that ends before `resume` returns leaves the next submission, and its refusal, to `resume`.
      handed_over.recv_timeout(limit()).expect("resume returns");
      refusing.0.store(2, Ordering::SeqCst);
      sender.send(thread::current().id()).expect("the test waits");
    }))
    .expect("a suspended context submits nothing");
  serialized.execute(Box::new(|| {})).expect("a suspended context submits nothing");
  serialized.resume().expect("the dispatcher takes the first sweep");
  resumed.send(()).expect("the first sweep waits");

  let first = threads.recv_timeout(limit()).expect("the first sweep runs");
  assert!(wait_until(|| log.has("uncaught")), "{:?}", log.errors());
  let context = system.execution_context();
  // Two tasks at once take both threads of the pool, so one of them would be the first again.
  let both = Arc::new(Barrier::new(2));
  for _ in 0..2 {
    let (after, both) = (after.clone(), Arc::clone(&both));
    let task = move || {
      both.wait();
      after.send(thread::current().id()).expect("the test waits");
    };
    context.execute(Box::new(task)).expect("the dispatcher takes the task");
  }
  let later = [(); 2].map(|()| threads.recv_timeout(limit()).expect("the pool has two threads again"));
  assert!(!later.contains(&first), "the sweep that was refused took its thread with it");
  let errors = log.errors();
  assert_eq!(
    errors,
    [
      "Dispatcher: executeTask was rejected twice!".to_owned(),
      format!("TaskInvocation: {REFUSED}"),
      format!("ActorSystemImpl(RefusedSweepReport): uncaught: handler failed at <{REFUSED}>"),
    ]
  );
  assert_eq!((serialized.to_string().as_str(), serialized.size()), ("On", 1));
}

/// Waits for its receive timeout once it is told how many tasks the pool refuses then.
struct Idle {
  refusing: Refusing,
  timeouts: Sender<()>,
}

impl Actor for Idle {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(refusals) = message.downcast_ref::<usize>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(Duration::from_millis(50)));
      self.refusing.0.store(*refusals, Ordering::SeqCst);
    } else if message.is::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      self.timeouts.send(()).expect("the test waits");
    }
    Ok(())
  }
}

/// `TaskHolder.executeTask` reports the refusal on the timer thread, and its `catch` covers nothing
/// of `reportFailure` (`LightArrayRevolverScheduler.scala:403-414`). The thread ends, a new one takes
/// its place (`LightArrayRevolverScheduler.scala:307-330`), and later timeouts still come.
#[test]
fn a_report_that_panics_for_a_refused_receive_timeout_ends_the_timer_thread() {
  let (mut system, log, refusing) = system("RefusedTimeoutReport", |error| error.ends_with(REFUSED));
  let (timeouts, received) = channel();
  let props = Props::new(move || Idle { refusing: refusing.clone(), timeouts: timeouts.clone() });
  let idle = system.actor_of(props);

  idle.tell(2_usize, idle.no_sender());
  assert!(wait_until(|| log.has("uncaught")), "{:?}", log.errors());
  let errors = log.errors();
  let report = errors.iter().position(|error| error.ends_with(REFUSED)).expect("the refusal is reported");
  assert!(errors[report + 1].contains("exception on LARS"), "{errors:?}");
  let uncaught = format!("ActorSystemImpl(RefusedTimeoutReport): uncaught: handler failed at <{REFUSED}>");
  assert!(errors[report + 2..].contains(&uncaught), "{errors:?}");

  idle.tell(0_usize, idle.no_sender());
  received.recv_timeout(limit()).expect("the new timer thread goes on");
}
