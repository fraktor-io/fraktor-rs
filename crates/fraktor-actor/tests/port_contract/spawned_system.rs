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
use std::io::{self, Write};
use std::process::Command;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::spawn_system;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::SupervisorStrategy;
use fraktor_actor_kernel::kernel::actor::{
  system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::calculate_delay;
use tokio::runtime::Builder;
use tokio::sync::mpsc;
use tokio::time::{sleep_until, Instant};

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
      .expect("the driver joins")
      .expect("the system terminates");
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
  let runtime = Builder::new_current_thread().enable_time().start_paused(true).build().unwrap();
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
    running.shutdown().await.expect("the driver joins").expect("the system terminates");
  });
}

struct Hook {
  system_guardian: ActorRef,
  notified: mpsc::UnboundedSender<()>,
}

impl Actor for Hook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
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
  let (notified, mut notice) = mpsc::unbounded_channel();
  let (running, (hook, sender)) =
    spawn_system(runtime.handle(), "TokioShutdown", ActorSystemSetup::empty(), |system| {
      let sender = system.dead_letters();
      let system_guardian = system.resolve_actor_ref(&sender.path().parent().with_child("system"));
      let holder = system.function_ref("holder", |_: Option<&ActorRef>, _: Message| {});
      let hook = system
        .downgrade()
        .try_spawn_child(
          &holder,
          Props::new(move || Hook { system_guardian: system_guardian.clone(), notified: notified.clone() }),
          Some("hook"),
          SupervisorStrategy::default_strategy(),
        )
        .expect("the live holder takes the hook");
      system.run_until_idle();
      (hook, sender)
    });
  let terminated = running.when_terminated();

  runtime.block_on(async {
    let answer = tokio::spawn(async move {
      notice.recv().await.expect("the hook receives its notice");
      hook.tell("release", sender);
    });
    timeout(upper_bound(SHUTDOWN_LIMIT), running.shutdown())
      .await
      .expect("the driver delivers the answer")
      .expect("the driver joins")
      .expect("the system terminates");
    answer.await.expect("the hook answered");
    assert!(terminated.is_completed());
  });
}

const BLOCKING_STEP: Duration = Duration::from_millis(100);
const PROBE_PERIOD: Duration = Duration::from_millis(10);
const PROBE_WINDOW: Duration = Duration::from_secs(1);

// A factor below 1 must not shrink the step under `LATE_LIMIT`, or a step that
// blocks the runtime worker would go unseen.
fn blocking_step() -> Duration {
  TestTimeFactor::from_env().dilated(BLOCKING_STEP).max(BLOCKING_STEP)
}
const LATE_LIMIT: Duration = Duration::from_millis(50);

async fn worst_wake_delay(
  trigger: impl FnOnce() + Send + 'static,
  mut finished: mpsc::UnboundedReceiver<()>,
) -> Duration {
  tokio::spawn(async move {
    let start = Instant::now();
    trigger();
    let mut worst = Duration::ZERO;
    let window = TestTimeFactor::from_env().dilated(PROBE_WINDOW).max(PROBE_WINDOW);
    let ticks = u32::try_from(window.as_nanos() / PROBE_PERIOD.as_nanos()).expect("the probe has a u32 count of ticks");
    for tick in 1..=ticks {
      let due = start + PROBE_PERIOD * tick;
      sleep_until(due).await;
      worst = worst.max(due.elapsed());
    }
    finished.try_recv().expect("the blocking work finished during the probe");
    worst
  })
  .await
  .expect("the probe finishes")
}

struct BlockingActor(mpsc::UnboundedSender<()>);

impl Actor for BlockingActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    thread::sleep(blocking_step());
    self.0.send(()).expect("the probe is waiting");
    Ok(())
  }
}

#[test]
fn blocking_actor_steps_leave_the_runtime_worker_free() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (done, finished) = mpsc::unbounded_channel();
  let (running, (actor, sender)) =
    spawn_system(runtime.handle(), "BlockingActor", ActorSystemSetup::empty(), |system| {
      (system.actor_of(Props::new(move || BlockingActor(done.clone()))), system.dead_letters())
    });

  runtime.block_on(async {
    let worst = worst_wake_delay(move || actor.tell((), sender), finished).await;
    running.shutdown().await.expect("the driver joins").expect("the system terminates");
    eprintln!("actor step: worst wake delay {worst:?}");
    assert!(worst < LATE_LIMIT, "actor step delayed another task by {worst:?}");
  });
}

#[test]
fn blocking_scheduler_callbacks_leave_the_runtime_worker_free() {
  let runtime = Builder::new_current_thread().enable_time().build().unwrap();
  let (done, finished) = mpsc::unbounded_channel();
  let (running, (scheduler, executor)) =
    spawn_system(runtime.handle(), "BlockingScheduler", ActorSystemSetup::empty(), |system| {
      (system.scheduler(), system.default_task_executor())
    });
  let callback = FnSchedulerTask::new(move || {
    thread::sleep(blocking_step());
    done.send(()).expect("the probe is waiting");
  });

  runtime.block_on(async {
    let schedule = move || {
      scheduler
        .schedule_once(Duration::from_millis(30), Arc::new(callback), executor)
        .expect("the wheel accepts the timer");
    };
    let worst = worst_wake_delay(schedule, finished).await;
    running.shutdown().await.expect("the driver joins").expect("the system terminates");
    eprintln!("scheduler callback: worst wake delay {worst:?}");
    assert!(worst < LATE_LIMIT, "scheduler callback delayed another task by {worst:?}");
  });
}
