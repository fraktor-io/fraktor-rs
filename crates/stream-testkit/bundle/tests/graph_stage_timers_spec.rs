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

//! Port of `stream-tests/.../scaladsl/GraphStageTimersSpec.scala` (#1893).
//!
//! The original's side channel is an async callback into the stage; here the test invokes the
//! stage through the interpreter's callback entry. The probe actor is a shared log of ticks,
//! and the clock is advanced by hand.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  fmt::Debug,
  sync::{mpsc, Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry, StageTimers, TimerHandler, TimerKey},
  attributes::{Attributes, SyncProcessingLimitAttribute},
  error::StreamError,
  interpreter::GraphInterpreter,
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeChain, AsyncTimeProbe};

use crate::virtual_time_system::VirtualTimeSystem;

const TEST_SINGLE_TIMER: TimerKey = TimerKey::new(1);
const TEST_SINGLE_TIMER_RESUBMIT: TimerKey = TimerKey::new(2);
const TEST_CANCEL_TIMER: TimerKey = TimerKey::new(3);
const TEST_REPEATED_TIMER: TimerKey = TimerKey::new(4);
const TICK: TimerKey = TimerKey::new(5);
const STAGE: usize = 1;

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn protocol(error: impl Debug) -> StreamError {
  StreamError::from_message(format!("{error:?}"))
}

type Log = Arc<Mutex<Vec<(Duration, String)>>>;

struct PassIn;

impl InHandler for PassIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: i32 = cx.grab(InletId::new(0))?;
    cx.push(OutletId::new(0), element).map_err(protocol)
  }
}

struct PullIn;

impl OutHandler for PullIn {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(protocol)
  }
}

// `TestStage`: logs `Tick(n)` to the probe on every timer.
struct TestStageTimer {
  log: Log,
  tick_count: u32,
  timers: StageTimers,
}

impl TimerHandler for TestStageTimer {
  fn on_timer(&mut self, _cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    self.tick_count += 1;
    let at = Duration::from_nanos((self.timers.now_nanos() - 1_000_000_000).unsigned_abs());
    self.log.lock().expect("log").push((at, format!("Tick({})", self.tick_count)));
    if key == TEST_SINGLE_TIMER_RESUBMIT && self.tick_count == 1 {
      self.timers.schedule_once(TEST_SINGLE_TIMER_RESUBMIT, ms(500)).map_err(StreamError::from_error)?;
    } else if key == TEST_REPEATED_TIMER && self.tick_count == 5 {
      self.timers.cancel(TEST_REPEATED_TIMER);
    }
    Ok(())
  }
}

fn test_stage(log: Log) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |chain| {
    chain.via(move |id, i, o, registry: &StageTimerRegistry| {
      let mut logic = StageLogic::new(vec![i], vec![o]);
      logic.set_in_handler(0, Box::new(PassIn));
      logic.set_out_handler(0, Box::new(PullIn));
      registry.install(
        &mut logic,
        id,
        Box::new(TestStageTimer { log, tick_count: 0, timers: registry.stage_timers(id) }),
      );
      logic
    })
  }
}

/// `Source.maybe.via(TestStage).to(Sink.ignore)` with its side channel.
fn setup_isolated_stage() -> (AsyncTimeProbe<i32, i32>, Log, StageTimers) {
  let log: Log = Arc::new(Mutex::new(Vec::new()));
  let probe = AsyncTimeProbe::<i32, i32>::manual(test_stage(log.clone()));
  let timers = probe.registry().stage_timers(STAGE);
  (probe, log, timers)
}

fn ticks(log: &Log) -> Vec<(Duration, String)> {
  log.lock().expect("log").clone()
}

#[test]
fn graph_stage_timer_support_must_receive_single_shot_timer() {
  let (mut probe, log, timers) = setup_isolated_stage();
  probe.invoke(STAGE, |_| timers.schedule_once(TEST_SINGLE_TIMER, ms(500)).map_err(StreamError::from_error));
  probe.advance(ms(1000));
  let seen = ticks(&log);
  assert_eq!(seen.len(), 1, "{seen:?}");
  assert_eq!(seen[0].1, "Tick(1)");
  assert!((ms(500)..=ms(1000)).contains(&seen[0].0), "{seen:?}");
  probe.advance(ms(1000));
  assert_eq!(ticks(&log).len(), 1, "expectNoMessage(1.second)");
}

#[test]
fn graph_stage_timer_support_must_resubmit_single_shot_timer() {
  let (mut probe, log, timers) = setup_isolated_stage();
  probe.invoke(STAGE, |_| timers.schedule_once(TEST_SINGLE_TIMER_RESUBMIT, ms(500)).map_err(StreamError::from_error));
  probe.advance(ms(1000));
  let seen = ticks(&log);
  assert_eq!(seen.len(), 2, "{seen:?}");
  assert_eq!((seen[0].1.as_str(), seen[1].1.as_str()), ("Tick(1)", "Tick(2)"));
  assert!((ms(500)..=ms(1000)).contains(&seen[0].0) && seen[1].0 - seen[0].0 <= ms(1000), "{seen:?}");
  probe.advance(ms(1000));
  assert_eq!(ticks(&log).len(), 2, "expectNoMessage(1.second)");
}

#[test]
fn graph_stage_timer_support_must_correctly_cancel_a_named_timer() {
  let (mut probe, log, timers) = setup_isolated_stage();
  let acked = Arc::new(Mutex::new(false));
  let ack = acked.clone();
  probe.invoke(STAGE, |_| {
    timers.schedule_once(TEST_CANCEL_TIMER, ms(1)).map_err(StreamError::from_error)?;
    timers.cancel(TEST_CANCEL_TIMER);
    *ack.lock().expect("ack") = true;
    timers.schedule_once(TEST_CANCEL_TIMER, ms(500)).map_err(StreamError::from_error)
  });
  assert!(*acked.lock().expect("ack"), "TestCancelTimerAck");
  probe.advance(ms(1000));
  let seen = ticks(&log);
  assert_eq!(seen.len(), 1, "{seen:?}");
  assert!((ms(300)..=ms(1000)).contains(&seen[0].0), "{seen:?}");
  probe.advance(ms(1000));
  assert_eq!(ticks(&log).len(), 1, "expectNoMessage(1.second)");
}

#[test]
fn graph_stage_timer_support_must_receive_and_cancel_a_repeated_timer() {
  let (mut probe, log, timers) = setup_isolated_stage();
  probe.invoke(STAGE, |_| {
    timers.schedule_with_fixed_delay(TEST_REPEATED_TIMER, ms(100), ms(100)).map_err(StreamError::from_error)
  });
  probe.advance(ms(2000));
  assert_eq!(ticks(&log).len(), 5, "{:?}", ticks(&log));
  probe.advance(ms(1000));
  assert_eq!(ticks(&log).len(), 5, "expectNoMessage(1.second)");
}

// `TestStage2`: pushes its tick count downstream on each of three ticks.
struct TickTimer {
  tick_count: i32,
  timers: StageTimers,
}

impl TimerHandler for TickTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.tick_count += 1;
    if cx.is_available_out(OutletId::new(0)) {
      cx.push(OutletId::new(0), self.tick_count).map_err(protocol)?;
    }
    if self.tick_count == 3 {
      self.timers.cancel(TICK);
    }
    Ok(())
  }
}

struct IgnoreIn;

impl InHandler for IgnoreIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct IgnorePull;

impl OutHandler for IgnorePull {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn graph_stage_timer_support_must_produce_scheduled_ticks_as_expected() {
  let stage2 = |chain: AsyncTimeChain| {
    chain.via(|id, i, o, registry: &StageTimerRegistry| {
      let mut logic = StageLogic::new(vec![i], vec![o]);
      let timers = registry.stage_timers(id);
      let start = timers.clone();
      logic.set_pre_start(move |_| {
        start.schedule_with_fixed_delay(TICK, ms(100), ms(100)).map_err(StreamError::from_error)
      });
      logic.set_in_handler(0, Box::new(IgnoreIn));
      logic.set_out_handler(0, Box::new(IgnorePull));
      registry.install(&mut logic, id, Box::new(TickTimer { tick_count: 0, timers }));
      logic
    })
  };
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(stage2);
  probe.request(5).expect_next(1).expect_next(2).expect_next(3);
  probe.expect_no_message(ms(1000));
  probe.send_complete().expect_complete();
}

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

struct ThrowingTimer(StreamError);

impl TimerHandler for ThrowingTimer {
  fn on_timer(&mut self, _cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    Err(self.0.clone())
  }
}

#[test]
fn graph_stage_timer_support_must_propagate_error_if_on_timer_throws_an_exception() {
  let exception = StreamError::from_error(Te("Expected exception to the rule"));
  let thrown = exception.clone();
  let throwing = |chain: AsyncTimeChain| {
    chain.via(move |id, i, o, registry: &StageTimerRegistry| {
      let mut logic = StageLogic::new(vec![i], vec![o]);
      let timers = registry.stage_timers(id);
      logic.set_pre_start(move |_| timers.schedule_once(TICK, ms(100)).map_err(StreamError::from_error));
      logic.set_in_handler(0, Box::new(IgnoreIn));
      logic.set_out_handler(0, Box::new(PullIn));
      registry.install(&mut logic, id, Box::new(ThrowingTimer(thrown)));
      logic
    })
  };
  let mut probe = AsyncTimeProbe::<i32, i32>::manual(throwing);
  probe.request(1);
  let error = probe.expect_error();
  assert!(error.same_instance(&exception), "expected {exception:?}, got {error:?}");
}

fn timed_stage(registry: &StageTimerRegistry, handler: impl TimerHandler + 'static) -> GraphInterpreter {
  let mut stage = StageLogic::new(vec![], vec![]);
  stage.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  registry.install(&mut stage, 0, Box::new(handler));
  GraphInterpreter::new(vec![stage], vec![])
}

#[test]
fn graph_stage_timer_support_must_fire_fixed_rate_without_drift() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let timers = registry.stage_timers(0);
  let mut interpreter =
    timed_stage(&registry, TestStageTimer { log: Arc::default(), tick_count: 0, timers: timers.clone() });
  interpreter.init();
  timers.schedule_at_fixed_rate(TICK, ms(30), ms(100)).expect("positive interval");
  clock.advance(ms(225));
  for deadline in [130_000_000, 230_000_000] {
    assert_eq!(registry.fire_due(&mut interpreter, 1), 1);
    assert_eq!(registry.next_deadline(), Some(deadline));
  }
  assert_eq!(registry.fire_due(&mut interpreter, 1), 0);
  clock.advance(ms(5));
  assert_eq!(registry.fire_due(&mut interpreter, 1), 1);
  assert_eq!(registry.next_deadline(), Some(330_000_000));
}

struct InterleavingTimer {
  events: mpsc::Sender<&'static str>,
  callback: AsyncCallback<()>,
  ticks: usize,
}

impl TimerHandler for InterleavingTimer {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    self.ticks += 1;
    self.events.send("tick").expect("record timer");
    if self.ticks == 1 {
      self.callback.invoke(());
    } else if self.ticks == 3 {
      cx.complete_stage();
    }
    Ok(())
  }
}

#[test]
fn graph_stage_timer_support_fixed_rate_interleaves_with_async_input_on_actor() {
  let mut system = VirtualTimeSystem::start();
  let registry = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let limited = Attributes::from_attribute(SyncProcessingLimitAttribute::new(1));
  let materializer = system.materializer.with_attributes(limited);
  let (events, received) = mpsc::channel();
  let mut stage = StageLogic::new(vec![], vec![]);
  let side = events.clone();
  let callback = stage.async_callback(move |_, ()| {
    side.send("async").expect("record callback");
    Ok(())
  });
  let timers = registry.stage_timers(0);
  stage.set_pre_start(move |cx| {
    cx.set_keep_going(true);
    timers.schedule_at_fixed_rate(TICK, ms(10), ms(10)).map_err(protocol)
  });
  registry.install(&mut stage, 0, Box::new(InterleavingTimer { events, callback, ticks: 0 }));
  materializer
    .materialize_interpreter(GraphInterpreter::new(vec![stage], vec![]), Some(registry.clone()))
    .expect("stage");
  system.rest();
  let mut seen = || {
    system.advance(ms(10));
    received.try_iter().collect::<Vec<_>>()
  };
  // The scheduler counts from its next tick, so the first run may take one tick more.
  let first = seen();
  let first = if first.is_empty() { seen() } else { first };
  assert_eq!([first, seen(), seen()], [vec!["tick", "async"], vec!["tick"], vec!["tick"]]);
  assert_eq!((registry.has_handler(0), registry.queued()), (false, 0));
}

#[test]
fn graph_stage_timer_support_rejects_a_zero_period_without_changing_the_key() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
  let timers = registry.stage_timers(0);
  let mut interpreter =
    timed_stage(&registry, TestStageTimer { log: Arc::default(), tick_count: 0, timers: timers.clone() });
  interpreter.init();

  assert!(matches!(
    timers.schedule_at_fixed_rate(TICK, Duration::ZERO, Duration::ZERO),
    Err(ScheduleError::InvalidPeriod(_))
  ));
  assert!(matches!(
    timers.schedule_with_fixed_delay(TICK, Duration::ZERO, Duration::ZERO),
    Err(ScheduleError::InvalidPeriod(_))
  ));
  assert_eq!(registry.slot(0, TICK), None);
  assert_eq!(registry.queued(), 0);

  timers.schedule_once(TICK, ms(30)).expect("the timer is scheduled");
  let slot = registry.slot(0, TICK);
  assert!(matches!(timers.schedule_at_fixed_rate(TICK, ms(5), Duration::ZERO), Err(ScheduleError::InvalidPeriod(_))));
  assert!(matches!(
    timers.schedule_with_fixed_delay(TICK, ms(5), Duration::ZERO),
    Err(ScheduleError::InvalidPeriod(_))
  ));
  assert_eq!(registry.slot(0, TICK), slot);
  assert_eq!(registry.next_deadline(), Some(30_000_000));
  assert_eq!(registry.queued(), 1);
  clock.advance(ms(30));
  assert_eq!(registry.fire_due(&mut interpreter, 1), 1);
  assert!(!timers.is_active(TICK));
  assert_eq!(registry.queued(), 0);
}
