// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko v2.0.0 CircuitBreakerStressSpec:30-92.

use core::time::Duration;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, ScheduleError};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerError, CircuitBreakerSettings,
};
use fraktor_actor_kernel::kernel::pattern::pipe_to;
use fraktor_actor_port::{execution_host, Clock};
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use tokio::runtime::{Builder, Handle};
use tokio::sync::oneshot;

const ACTOR_COUNT: usize = 3;
const INITIAL_JOBS: usize = 1_001;
const CALL_TIMEOUT: Duration = Duration::from_millis(200);
const RESET_TIMEOUT: Duration = Duration::from_secs(200);
const STRESS_TIME: Duration = Duration::from_secs(3);

struct JobDone;
struct GetResult;

#[derive(Clone, Copy, Debug, Default)]
struct Counts {
  done: usize,
  timeout: usize,
  failed: usize,
  open: usize,
}

struct StressActor {
  breaker: CircuitBreaker,
  runtime: Handle,
  counts: Counts,
}

impl StressActor {
  fn start_job(&self, ctx: &ActorContext<'_>) {
    let recipient = ctx.self_ref();
    let sender = recipient.no_sender();
    let scheduler = ctx.scheduler();
    let executor = ctx.system().default_task_executor();
    let call = self.breaker.call_with_circuit_breaker(move || {
      let (complete, finished) = oneshot::channel();
      let delay = Duration::from_millis(execution_host().random_u64() % 300);
      let complete = Mutex::new(Some(complete));
      let fulfill = FnSchedulerTask::new(move || {
        let complete = complete.lock().unwrap().take();
        if let Some(complete) = complete {
          let _ = complete.send(JobDone);
        }
      });
      let scheduled = scheduler.schedule_once(delay, Arc::new(fulfill), executor);
      Ok(async move {
        scheduled?;
        Ok::<_, ScheduleError>(finished.await.expect("the scheduler completes the job"))
      })
    });
    drop(self.runtime.spawn(async move { pipe_to(call, &recipient, sender).await }));
  }

  fn record_failure(&mut self, status: &Status) {
    match status.cause().and_then(|cause| cause.downcast_ref::<CircuitBreakerError<ScheduleError>>()) {
      | Some(CircuitBreakerError::Open(_)) => self.counts.open += 1,
      | Some(CircuitBreakerError::Timeout(_)) => self.counts.timeout += 1,
      | _ => self.counts.failed += 1,
    }
  }
}

impl Actor for StressActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<JobDone>().is_some() {
      self.counts.done += 1;
      self.start_job(ctx);
    } else if let Some(failure) = message.downcast_ref::<Status>() {
      self.record_failure(failure);
      self.start_job(ctx);
    } else if message.downcast_ref::<GetResult>().is_some() {
      ctx.sender().tell(self.counts, ctx.self_ref());
    }
    Ok(())
  }
}

struct StressClock(Instant);

impl Clock for StressClock {
  fn monotonic(&self) -> Duration {
    self.0.elapsed()
  }
}

#[test]
fn circuit_breaker_stress_spec() {
  let runtime = Builder::new_multi_thread().worker_threads(2).build().unwrap();
  let mut spec = FraktorSpec::new("CircuitBreakerStressSpec");
  let mute_dead_letters = EventFilter::warning().pattern("^received dead letter");
  spec.filter_events(&[mute_dead_letters], |spec| stress(spec, runtime.handle()));
}

fn stress(spec: &mut FraktorSpec, runtime: &Handle) {
  let breaker = CircuitBreaker::new(
    spec.system().scheduler(),
    spec.system().execution_context(),
    CircuitBreakerSettings::new(5, CALL_TIMEOUT, RESET_TIMEOUT),
    Arc::new(StressClock(Instant::now())),
  );
  let actors = (0..ACTOR_COUNT)
    .map(|_| {
      let breaker = breaker.clone();
      let runtime = runtime.clone();
      spec.system_mut().actor_of(Props::new(move || StressActor {
        breaker: breaker.clone(),
        runtime: runtime.clone(),
        counts: Counts::default(),
      }))
    })
    .collect::<Vec<_>>();
  let sender = spec.test_actor();
  for _ in 0..INITIAL_JOBS {
    for actor in &actors {
      actor.tell(JobDone, sender.clone());
    }
  }
  let deadline = Instant::now() + spec.test_kit_settings().dilated(STRESS_TIME);
  while Instant::now() < deadline {
    if !spec.system_mut().run_one() {
      thread::yield_now();
    }
  }
  for actor in actors {
    actor.tell(GetResult, sender.clone());
    let counts = spec.expect_msg_type::<Counts>();
    assert_eq!(counts.failed, 0, "{counts:?}");
    assert!(counts.done >= INITIAL_JOBS, "{counts:?}");
  }
  spec.terminate();
}
