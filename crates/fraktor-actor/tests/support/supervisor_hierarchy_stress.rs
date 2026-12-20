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

//! Support actors and scheduler driver for `SupervisorHierarchySpec` case 6
//! ("survive being stressed", Pekko v2.0.0 `SupervisorHierarchySpec.scala:75-760,916-941`).

use core::fmt;
use core::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use core::time::Duration;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  InitializeLogger, LogLevel, LoggerInitialized, LoggerSpec, LoggersSetup,
};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, FailureKind, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit::{ReceiveWhile, TestKit};

const SYSTEM_NAME: &str = "SupervisorHierarchySpec";
const HIERARCHY_DISPATCHER: &str = "hierarchy";
const HIERARCHY_THREAD_PREFIX: &str = "SupervisorHierarchySpec-hierarchy";
const TREE_SIZE: usize = 500;
const TREE_BREADTH: usize = 6;
const WORK_MULTIPLIER: usize = 1_000;
const WORK_SCHEDULE: Duration = Duration::from_millis(50);
const STRESS_SEED: u64 = 0x5EED_0000_0003;

#[derive(Clone, Debug)]
struct Ready(ActorRef);

#[derive(Clone, Debug)]
struct Died(ActorPath);

#[derive(Clone, Copy, Debug)]
struct Abort;

#[derive(Clone, Copy, Debug)]
struct PingOfDeath;

#[derive(Clone, Copy, Debug)]
struct PongOfDeath;

#[derive(Clone, Copy, Debug)]
struct InitMsg;

#[derive(Clone, Copy, Debug)]
struct Work;

#[derive(Clone, Copy, Debug)]
struct Dump(usize);

#[derive(Clone, Debug)]
struct ErrorLog {
  msg: String,
}

#[derive(Clone, Debug)]
struct StressFailure {
  directive: Directive,
  stop: bool,
  depth: i32,
  fail_pre: Arc<AtomicI32>,
  fail_post: Arc<AtomicI32>,
  fail_constr: i32,
  stop_kids: usize,
}

impl StressFailure {
  fn new(
    directive: Directive,
    stop: bool,
    depth: i32,
    fail_pre: i32,
    fail_post: i32,
    fail_constr: i32,
    stop_kids: usize,
  ) -> Self {
    Self {
      directive,
      stop,
      depth,
      fail_pre: Arc::new(AtomicI32::new(fail_pre)),
      fail_post: Arc::new(AtomicI32::new(fail_post)),
      fail_constr,
      stop_kids,
    }
  }

  fn snapshot(&self) -> Self {
    Self::new(
      self.directive,
      self.stop,
      self.depth,
      self.fail_pre.load(Ordering::Acquire),
      self.fail_post.load(Ordering::Acquire),
      self.fail_constr,
      self.stop_kids,
    )
  }

  fn with_depth(&self, depth: i32) -> Self {
    Self {
      directive: self.directive,
      stop: self.stop,
      depth,
      fail_pre: Arc::clone(&self.fail_pre),
      fail_post: Arc::clone(&self.fail_post),
      fail_constr: self.fail_constr,
      stop_kids: self.stop_kids,
    }
  }

  fn with_fail_constr(&self, fail_constr: i32) -> Self {
    Self {
      directive: self.directive,
      stop: self.stop,
      depth: self.depth,
      fail_pre: Arc::clone(&self.fail_pre),
      fail_post: Arc::clone(&self.fail_post),
      fail_constr,
      stop_kids: self.stop_kids,
    }
  }

  fn take_fail_pre(&self) -> bool {
    self.fail_pre.try_update(Ordering::AcqRel, Ordering::Acquire, |v| (v > 0).then_some(v - 1)).is_ok()
  }

  fn take_fail_post(&self) -> bool {
    self.fail_post.try_update(Ordering::AcqRel, Ordering::Acquire, |v| (v > 0).then_some(v - 1)).is_ok()
  }
}

impl fmt::Display for StressFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "Failure({:?},{},{},{},{},{},{})",
      self.directive,
      self.stop,
      self.depth,
      self.fail_pre.load(Ordering::Relaxed),
      self.fail_post.load(Ordering::Relaxed),
      self.fail_constr,
      self.stop_kids,
    )
  }
}

impl std::error::Error for StressFailure {}

struct DeterministicRng {
  state: u64,
}

impl DeterministicRng {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn next_f32(&mut self) -> f32 {
    let bits = (self.next_u64() >> 40) as u32;
    (bits as f32) / ((1u32 << 24) as f32)
  }

  fn next_usize(&mut self, bound: usize) -> usize {
    (self.next_u64() % (bound as u64)) as usize
  }

  fn random012(&mut self) -> i32 {
    let x = self.next_f32();
    if x > 0.1 {
      0
    } else if x > 0.03 {
      1
    } else {
      2
    }
  }
}

struct HierarchyState {
  kids: Arc<Vec<(ActorPath, usize)>>,
  fail_constr: Option<StressFailure>,
}

#[derive(Default)]
struct StateCache {
  entries: Mutex<HashMap<ActorPath, HierarchyState>>,
  ignore_fail_constr: AtomicBool,
  suspend_events: AtomicUsize,
  resume_events: AtomicUsize,
  work_done: AtomicUsize,
  phase_code: AtomicUsize,
  ping_count: AtomicUsize,
  idle_count: AtomicUsize,
  finished: AtomicBool,
}

impl StateCache {
  fn take_fail_constr(&self, path: &ActorPath) -> Option<StressFailure> {
    if self.ignore_fail_constr.load(Ordering::Acquire) {
      return None;
    }
    let mut map = self.entries.lock().expect("state cache lock");
    let entry = map.get_mut(path)?;
    let f = entry.fail_constr.as_ref()?;
    if f.fail_constr <= 0 {
      return None;
    }
    let thrown = f.clone();
    entry.fail_constr = Some(f.with_fail_constr(f.fail_constr - 1));
    Some(thrown)
  }

  fn put_state(&self, path: ActorPath, state: HierarchyState) {
    self.entries.lock().expect("state cache lock").insert(path, state);
  }

  fn set_fail_constr(&self, path: &ActorPath, failure: StressFailure) {
    if let Some(entry) = self.entries.lock().expect("state cache lock").get_mut(path) {
      entry.fail_constr = Some(failure);
    }
  }

  fn snapshot_kids(&self, path: &ActorPath) -> Arc<Vec<(ActorPath, usize)>> {
    let map = self.entries.lock().expect("state cache lock");
    let entry = map.get(path).expect("hierarchy state present");
    Arc::clone(&entry.kids)
  }

  fn kid_size(&self, parent: &ActorPath, child: &ActorPath) -> Option<usize> {
    self
      .entries
      .lock()
      .expect("state cache lock")
      .get(parent)
      .and_then(|entry| entry.kids.iter().find(|(path, _)| path == child).map(|(_, size)| *size))
  }
}

struct HierarchyInterceptor {
  cache: Arc<StateCache>,
}

impl MessageDispatcherInterceptor for HierarchyInterceptor {
  fn suspend(&self, _actor: &ActorRef) {
    self.cache.suspend_events.fetch_add(1, Ordering::Relaxed);
  }

  fn resume(&self, _actor: &ActorRef) {
    self.cache.resume_events.fetch_add(1, Ordering::Relaxed);
  }
}

struct ManualWorkFlag(AtomicBool);

impl Cancellable for ManualWorkFlag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

struct ScheduledWork {
  deadline: Duration,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  cancel: Arc<ManualWorkFlag>,
}

struct ManualWorkState {
  now: Duration,
  pending: Vec<ScheduledWork>,
}

struct ManualWorkScheduler {
  state: Mutex<ManualWorkState>,
  waker: Condvar,
}

impl ManualWorkScheduler {
  fn new() -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(ManualWorkState { now: Duration::ZERO, pending: Vec::new() }),
      waker: Condvar::new(),
    })
  }

  fn advance_next(&self) -> bool {
    let due = {
      let mut state = self.state.lock().expect("scheduler lock");
      let Some(next_deadline) = state.pending.iter().filter(|e| !e.cancel.is_cancelled()).map(|e| e.deadline).min()
      else {
        return false;
      };
      if next_deadline > state.now {
        state.now = next_deadline;
      }
      let now = state.now;
      let mut ready = Vec::new();
      let mut remaining = Vec::new();
      for entry in state.pending.drain(..) {
        if entry.cancel.is_cancelled() {
          continue;
        }
        if entry.deadline <= now {
          ready.push(entry);
        } else {
          remaining.push(entry);
        }
      }
      state.pending = remaining;
      ready
    };
    let ran = !due.is_empty();
    for entry in due {
      entry.executor.execute(Box::new(move || entry.task.run()));
    }
    ran
  }

  fn wait_for_pending(&self, timeout: Duration) {
    let state = self.state.lock().expect("scheduler lock");
    if state.pending.is_empty() {
      let (_guard, _) = self.waker.wait_timeout(state, timeout).expect("scheduler condvar");
    }
  }
}

impl Scheduler for ManualWorkScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let cancel = Arc::new(ManualWorkFlag(AtomicBool::new(false)));
    if delay.is_zero() {
      executor.execute(Box::new(move || task.run()));
      return Ok(cancel);
    }
    let mut state = self.state.lock().expect("scheduler lock");
    let deadline = state.now.saturating_add(delay);
    state.pending.push(ScheduledWork { deadline, task, executor, cancel: Arc::clone(&cancel) });
    self.waker.notify_one();
    Ok(cancel)
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("one-shot only".into()))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod("one-shot only".into()))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

#[derive(Default)]
struct IncarnationFlags {
  failed: AtomicBool,
  suspended: AtomicBool,
  pongs_to_go: AtomicUsize,
}

impl IncarnationFlags {
  fn set_for_directive(&self, directive: Directive) {
    match directive {
      | Directive::Restart => self.failed.store(true, Ordering::Release),
      | Directive::Resume => self.suspended.store(true, Ordering::Release),
      | Directive::Stop | Directive::Escalate => {},
    }
  }
}

fn unwrap_stress_failure(cause: &FailureCause) -> Option<(StressFailure, bool)> {
  if let Ok(Some(f)) = cause.with_ref::<StressFailure, _>(Clone::clone) {
    return Some((f, true));
  }
  if matches!(cause.kind(), FailureKind::PostRestart | FailureKind::Initialization) {
    if let Some(inner) = cause.cause() {
      if let Ok(Some(f)) = inner.with_ref::<StressFailure, _>(Clone::clone) {
        return Some((f, false));
      }
    }
  }
  None
}

fn unwrap_for_root_strategy(cause: &FailureCause) -> Option<StressFailure> {
  if let Some((f, _)) = unwrap_stress_failure(cause) {
    return Some(f);
  }
  let mut cursor = cause.original_cause();
  while let Some(orig) = cursor {
    if let Ok(Some(f)) = orig.with_ref::<StressFailure, _>(Clone::clone) {
      return Some(f);
    }
    cursor = orig.original_cause();
  }
  None
}

#[derive(Clone)]
struct HierarchyRecipe {
  size: usize,
  breadth: usize,
  listener: ActorRef,
  my_level: usize,
  self_path: ActorPath,
  rng: Arc<Mutex<DeterministicRng>>,
  cache: Arc<StateCache>,
}

impl HierarchyRecipe {
  fn child(&self, child_path: ActorPath, size: usize) -> Self {
    Self {
      size,
      breadth: self.breadth,
      listener: self.listener.clone(),
      my_level: self.my_level + 1,
      self_path: child_path,
      rng: Arc::clone(&self.rng),
      cache: Arc::clone(&self.cache),
    }
  }

  fn into_props(self) -> Props {
    Props::new(move || {
      if let Some(failure) = self.cache.take_fail_constr(&self.self_path) {
        std::panic::panic_any(failure);
      }
      Hierarchy { recipe: self.clone(), flags: Arc::new(IncarnationFlags::default()), pre_restart_called: false }
    })
    .with_dispatcher(HIERARCHY_DISPATCHER)
  }
}

struct Hierarchy {
  recipe: HierarchyRecipe,
  flags: Arc<IncarnationFlags>,
  pre_restart_called: bool,
}

impl Hierarchy {
  fn abort(&mut self, context: &mut ActorContext<'_>, msg: &str) {
    self.recipe.listener.tell(ErrorLog { msg: msg.to_string() }, context.self_ref());
    context.parent().tell(Abort, context.self_ref());
    context.stop(&context.self_ref());
  }

  fn check(&mut self, context: &mut ActorContext<'_>) -> bool {
    self.flags.suspended.store(false, Ordering::Release);
    if self.flags.failed.load(Ordering::Acquire) {
      self.abort(context, "processing message while failed");
      self.flags.failed.store(false, Ordering::Release);
      return false;
    }
    if context.self_ref().is_mailbox_suspended() {
      self.abort(context, "processing message while suspended");
      return false;
    }
    let current = thread::current();
    let name = current.name().unwrap_or("");
    if !name.starts_with(HIERARCHY_THREAD_PREFIX) {
      self.abort(context, &format!("running on wrong thread {name}"));
      return false;
    }
    true
  }

  fn spawn_child(&self, context: &mut ActorContext<'_>, name: &str, kid_size: usize) -> ActorRef {
    let child_path = self.recipe.self_path.with_child(name);
    let props = self.recipe.child(child_path, kid_size).into_props();
    let child = context.actor_of(props, name).expect("spawn hierarchy child");
    context.watch(&child)
  }
}

impl Actor for Hierarchy {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.recipe.listener.tell(Ready(context.self_ref()), context.self_ref());
    let s = self.recipe.size - 1;
    let mut kid_info = Vec::new();
    if s > 0 {
      let max_kids = self.recipe.breadth.min(s);
      let kids = self.recipe.rng.lock().expect("rng lock").next_usize(max_kids) + 1;
      let sizes = s / kids;
      let mut rest = s % kids;
      for id in 1..=kids {
        let kid_size = if rest > 0 {
          rest -= 1;
          sizes + 1
        } else {
          sizes
        };
        let child = self.spawn_child(context, &id.to_string(), kid_size);
        kid_info.push((child.path(), kid_size));
      }
    }
    self
      .recipe
      .cache
      .put_state(context.self_ref().path(), HierarchyState { kids: Arc::new(kid_info), fail_constr: None });
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    if self.pre_restart_called {
      self.abort(context, "preRestart called twice");
      return Ok(());
    }
    self.pre_restart_called = true;
    if let Ok(Some(f)) = reason.with_ref::<StressFailure, _>(Clone::clone) {
      for child in context.children().into_iter().take(f.stop_kids) {
        context.unwatch(&child);
        context.stop(&child);
      }
      if f.take_fail_pre() {
        return Err(ActorError::custom(f));
      }
    }
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    let self_path = context.self_ref().path();
    let kids = self.recipe.cache.snapshot_kids(&self_path);
    for (child_path, kid_size) in kids.iter() {
      let name = child_path.name();
      if context.child(name).is_none() {
        self.recipe.listener.tell(Died(child_path.clone()), context.self_ref());
        self.spawn_child(context, name, *kid_size);
      }
    }
    if context.children().len() != kids.len() {
      self.abort(context, &format!("invariant violated: {} != {}", kids.len(), context.children().len()));
      return Ok(());
    }
    let failure = match unwrap_stress_failure(reason) {
      | Some((f, true)) => Some(f),
      | Some((f, false)) if reason.kind() == FailureKind::PostRestart && reason.actor_path() == Some(&self_path) => {
        Some(f)
      },
      | _ => None,
    };
    if let Some(f) = failure {
      if f.take_fail_post() {
        return Err(ActorError::custom(f));
      }
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let failed = self.flags.failed.load(Ordering::Acquire);
    let suspended = self.flags.suspended.load(Ordering::Acquire);
    let self_path = self.recipe.self_path.clone();
    if failed || suspended {
      self
        .recipe
        .listener
        .tell(ErrorLog { msg: format!("not resumed ({failed}, {suspended})") }, self.recipe.listener.no_sender());
    } else {
      self.recipe.cache.put_state(self_path, HierarchyState { kids: Arc::new(Vec::new()), fail_constr: None });
    }
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let flags = Arc::clone(&self.flags);
    let my_level = self.recipe.my_level;
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      move |_child, cause| match unwrap_stress_failure(cause) {
        | Some(_) if flags.pongs_to_go.load(Ordering::Acquire) > 0 => Directive::Resume,
        | Some((f, _)) => {
          if f.depth > 0 {
            flags.set_for_directive(f.directive);
            std::panic::panic_any(f.with_depth(f.depth - 1));
          }
          if my_level > 3 && f.fail_post.load(Ordering::Acquire) == 0 && f.stop {
            Directive::Stop
          } else {
            f.directive
          }
        },
        | None => Directive::Resume,
      },
    )
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if !self.check(context) {
      return Ok(());
    }
    if let Some(f) = message.downcast_ref::<StressFailure>() {
      self.flags.set_for_directive(f.directive);
      self.recipe.cache.set_fail_constr(&context.self_ref().path(), f.snapshot());
      return Err(ActorError::custom(f.clone()));
    }
    if message == "ping" {
      context.sender().tell("pong", context.self_ref());
      return Ok(());
    }
    if let Some(Dump(level)) = message.downcast_ref::<Dump>().copied() {
      if level == 0 {
        self.abort(context, "dump");
      } else {
        for child in context.children() {
          child.tell(Dump(level - 1), context.self_ref());
        }
      }
      return Ok(());
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let dead_ref = terminated.target();
      if self.flags.pongs_to_go.load(Ordering::Acquire) == 0 {
        let name = dead_ref.path().name().to_string();
        let replaced = context.child(&name).is_some_and(|current| current != *dead_ref);
        if !replaced {
          self.recipe.listener.tell(Died(dead_ref.path()), context.self_ref());
          if let Some(kid_size) = self.recipe.cache.kid_size(&context.self_ref().path(), &dead_ref.path()) {
            self.spawn_child(context, &name, kid_size);
          }
        }
      }
      return Ok(());
    }
    if message.downcast_ref::<Abort>().is_some() {
      self.abort(context, "terminating");
      return Ok(());
    }
    if message.downcast_ref::<PingOfDeath>().is_some() {
      if self.recipe.size > 1 {
        let children = context.children();
        self.flags.pongs_to_go.store(children.len(), Ordering::Release);
        for child in children {
          child.tell(PingOfDeath, context.self_ref());
        }
      } else {
        context.stop(&context.self_ref());
        context.parent().tell(PongOfDeath, context.self_ref());
      }
      return Ok(());
    }
    if message.downcast_ref::<PongOfDeath>().is_some() {
      let remaining = self.flags.pongs_to_go.fetch_sub(1, Ordering::AcqRel) - 1;
      if remaining == 0 {
        context.stop(&context.self_ref());
        context.parent().tell(PongOfDeath, context.self_ref());
      }
    }
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum StressPhase {
  Idle,
  Init,
  Stress,
  Finishing,
  LastPing,
  Stopping,
  Failed,
}

struct StressTest {
  test_actor: ActorRef,
  size: usize,
  breadth: usize,
  phase: StressPhase,
  work_remaining: usize,
  rng: Arc<Mutex<DeterministicRng>>,
  cache: Arc<StateCache>,
  children: Vec<ActorRef>,
  active_children: Vec<ActorRef>,
  idle_children: Vec<ActorRef>,
  ping_children: HashSet<ActorRef>,
  hierarchy: Option<ActorRef>,
  ignore_not_resumed_logs: bool,
  errors: Vec<(ActorRef, ErrorLog)>,
}

impl StressTest {
  fn new(test_actor: ActorRef, size: usize, breadth: usize, cache: Arc<StateCache>) -> Self {
    Self {
      test_actor,
      size,
      breadth,
      phase: StressPhase::Idle,
      work_remaining: size * WORK_MULTIPLIER,
      rng: Arc::new(Mutex::new(DeterministicRng::new(STRESS_SEED))),
      cache,
      children: Vec::new(),
      active_children: Vec::new(),
      idle_children: Vec::new(),
      ping_children: HashSet::new(),
      hierarchy: None,
      ignore_not_resumed_logs: true,
      errors: Vec::new(),
    }
  }

  fn bury(&mut self, path: &ActorPath) {
    let dead_prefix = path.to_string();
    let dead_slash = format!("{dead_prefix}/");
    let is_descendant = |other: &ActorRef| {
      let other_str = other.path().to_string();
      other_str == dead_prefix || other_str.starts_with(&dead_slash)
    };
    self.active_children.retain(|c| !is_descendant(c));
    self.idle_children.retain(|c| !is_descendant(c));
    self.ping_children.retain(|c| !is_descendant(c));
  }

  fn schedule_work_retry(context: &ActorContext<'_>) {
    let self_ref = context.self_ref();
    let executor = context.default_task_executor();
    let schedule_result = context.scheduler().schedule_once(
      WORK_SCHEDULE,
      Arc::new(FnSchedulerTask::new(move || self_ref.tell(Work, self_ref.no_sender()))),
      executor,
    );
    if let Err(err) = schedule_result {
      panic!("schedule Work retry: {err:?}");
    }
  }

  fn deal_one_job(&mut self, context: &ActorContext<'_>) {
    let mut rng = self.rng.lock().expect("rng lock");
    let x = rng.next_f32();
    if x >= 0.5 {
      let pick = (((x - 0.5) * 2.0 * (self.idle_children.len() as f32)) as usize).min(self.idle_children.len() - 1);
      let target = self.idle_children.swap_remove(pick);
      self.ping_children.insert(target.clone());
      drop(rng);
      target.tell("ping", context.self_ref());
    } else {
      let scaled = if x >= 0.25 { x - 0.25 } else { x };
      let pick = ((scaled * 4.0 * (self.active_children.len() as f32)) as usize).min(self.active_children.len() - 1);
      let target = self.active_children[pick].clone();
      let dir = if x > 0.25 { Directive::Restart } else { Directive::Resume };
      let stop = rng.random012() > 0;
      let depth = rng.random012();
      let fail_pre = rng.random012();
      let fail_post = rng.random012();
      let fail_constr = rng.random012();
      let stop_kids = match rng.random012() {
        | 0 => 0,
        | 1 => rng.next_usize(self.breadth / 2),
        | _ => 1_000,
      };
      drop(rng);
      target
        .tell(StressFailure::new(dir, stop, depth, fail_pre, fail_post, fail_constr, stop_kids), context.self_ref());
    }
  }

  fn enter_last_ping(&mut self, context: &ActorContext<'_>) {
    self.phase = StressPhase::LastPing;
    let to_ping = core::mem::take(&mut self.idle_children);
    for child in to_ping {
      child.tell("ping", context.self_ref());
      self.ping_children.insert(child);
    }
  }

  fn enter_stopping(&mut self, context: &ActorContext<'_>) {
    self.phase = StressPhase::Stopping;
    self.ignore_not_resumed_logs = false;
    if let Some(hierarchy) = &self.hierarchy {
      hierarchy.tell(PingOfDeath, context.self_ref());
    }
  }

  fn handle_unhandled(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    if let Some(Ready(actor)) = message.downcast_ref::<Ready>() {
      self.active_children.push(actor.clone());
      self.children.push(actor.clone());
      self.idle_children.push(actor.clone());
    } else if let Some(err) = message.downcast_ref::<ErrorLog>() {
      if !err.msg.starts_with("not resumed") {
        self.errors.push((context.sender(), err.clone()));
        self.phase = StressPhase::Failed;
      }
    } else if message.downcast_ref::<Abort>().is_some() {
      self.phase = StressPhase::Failed;
    } else {
      self.test_actor.tell(format!("received unexpected msg in {:?}: {message:?}", self.phase), context.self_ref());
      context.stop(&context.self_ref());
    }
  }

  fn handle_stress(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    if message.downcast_ref::<Work>().is_some() {
      if self.idle_children.is_empty() {
        Self::schedule_work_retry(context);
      } else if self.work_remaining > 0 {
        self.deal_one_job(context);
        self.work_remaining -= 1;
        self.cache.work_done.fetch_add(1, Ordering::Relaxed);
        self.cache.ping_count.store(self.ping_children.len(), Ordering::Relaxed);
        self.cache.idle_count.store(self.idle_children.len(), Ordering::Relaxed);
        if self.idle_children.is_empty() {
          Self::schedule_work_retry(context);
        } else {
          context.self_ref().tell(Work, context.self_ref());
        }
      } else {
        self.cache.ignore_fail_constr.store(true, Ordering::Release);
        if self.ping_children.is_empty() {
          self.enter_last_ping(context);
        } else {
          self.phase = StressPhase::Finishing;
        }
      }
    } else if let Some(Died(path)) = message.downcast_ref::<Died>() {
      self.bury(path);
    } else if *message == "pong" {
      let sender = context.sender();
      if self.ping_children.remove(&sender) {
        self.idle_children.push(sender);
      }
    } else {
      self.handle_unhandled(context, message);
    }
  }

  fn handle_finishing_or_last_ping(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    let progressed = if *message == "pong" {
      let sender = context.sender();
      if self.ping_children.remove(&sender) {
        self.idle_children.push(sender);
      }
      true
    } else if let Some(Died(path)) = message.downcast_ref::<Died>() {
      self.bury(path);
      true
    } else {
      false
    };
    if progressed {
      if self.ping_children.is_empty() {
        if self.phase == StressPhase::Finishing {
          self.enter_last_ping(context);
        } else {
          self.enter_stopping(context);
        }
      }
    } else {
      self.handle_unhandled(context, message);
    }
  }

  fn handle_stopping(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    if message.downcast_ref::<PongOfDeath>().is_some() {
      return;
    }
    if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.hierarchy.as_ref() == Some(terminated.target()) {
        let undead = self.children.iter().filter(|child| !child.is_terminated()).count();
        if undead > 0 {
          self.test_actor.tell(format!("stressTestFailed ({undead} undead)"), context.self_ref());
        } else {
          self.test_actor.tell("stressTestSuccessful", context.self_ref());
        }
        context.stop(&context.self_ref());
        return;
      }
    }
    if let Some(err) = message.downcast_ref::<ErrorLog>() {
      self.errors.push((context.sender(), err.clone()));
      self.phase = StressPhase::Failed;
    } else {
      self.handle_unhandled(context, message);
    }
  }

  fn handle_failed(&mut self, context: &mut ActorContext<'_>, message: &Message) {
    if let Some(err) = message.downcast_ref::<ErrorLog>() {
      if !err.msg.starts_with("not resumed") || !self.ignore_not_resumed_logs {
        self.errors.push((context.sender(), err.clone()));
      }
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      if self.hierarchy.as_ref() == Some(terminated.target()) {
        let summary = self
          .errors
          .iter()
          .take(5)
          .map(|(actor, err)| format!("{}: {}", actor.path(), err.msg))
          .collect::<Vec<_>>()
          .join("; ");
        self.test_actor.tell(format!("stressTestFailed: {summary}"), context.self_ref());
        context.stop(&context.self_ref());
      }
    }
  }
}

impl Actor for StressTest {
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      |_, cause| match unwrap_for_root_strategy(cause) {
        | Some(f) => f.directive,
        | None => Directive::Stop,
      },
    )
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.test_actor.tell("stressTestStopped", self.test_actor.no_sender());
    self.cache.finished.store(true, Ordering::Release);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match self.phase {
      | StressPhase::Idle => {
        if message.downcast_ref::<InitMsg>().is_some() {
          let head_path = context.self_ref().path().with_child("head");
          let recipe = HierarchyRecipe {
            size: self.size,
            breadth: self.breadth,
            listener: context.self_ref(),
            my_level: 0,
            self_path: head_path,
            rng: Arc::clone(&self.rng),
            cache: Arc::clone(&self.cache),
          };
          let head = context.actor_of(recipe.into_props(), "head").expect("spawn head");
          self.hierarchy = Some(context.watch(&head));
          self.phase = StressPhase::Init;
        } else {
          self.handle_unhandled(context, &message);
        }
      },
      | StressPhase::Init => {
        if let Some(Ready(actor)) = message.downcast_ref::<Ready>() {
          if self.children.contains(actor) {
            self.test_actor.tell("children not unique", context.self_ref());
            context.stop(&context.self_ref());
          } else {
            self.children.push(actor.clone());
            if self.children.len() == self.size {
              self.idle_children = self.children.clone();
              self.active_children = self.children.clone();
              self.phase = StressPhase::Stress;
              context.self_ref().tell(Work, context.self_ref());
            }
          }
        } else {
          self.handle_unhandled(context, &message);
        }
      },
      | StressPhase::Stress => self.handle_stress(context, &message),
      | StressPhase::Finishing | StressPhase::LastPing => self.handle_finishing_or_last_ping(context, &message),
      | StressPhase::Stopping => self.handle_stopping(context, &message),
      | StressPhase::Failed => self.handle_failed(context, &message),
    }
    Ok(())
  }
}

struct SilentLogger;

impl Actor for SilentLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
    }
    Ok(())
  }
}

type PanicHook = Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Send + Sync + 'static>;

struct ScopedPanicSilencer {
  previous: Option<PanicHook>,
}

impl ScopedPanicSilencer {
  fn install() -> Self {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(|info| {
      if info.payload().is::<StressFailure>() {
        return;
      }
      eprintln!("{info}");
    }));
    Self { previous: Some(previous) }
  }
}

impl Drop for ScopedPanicSilencer {
  fn drop(&mut self) {
    if !thread::panicking() {
      if let Some(previous) = self.previous.take() {
        std::panic::set_hook(previous);
      }
    }
  }
}

/// Runs `SupervisorHierarchySpec` case 6 ("survive being stressed") at full
/// upstream scale: 500 actors, breadth 6, 500,000 `Work` packages.
pub(crate) fn run_survive_being_stressed() {
  let _panic_guard = ScopedPanicSilencer::install();
  let cache = Arc::new(StateCache::default());
  let scheduler = ManualWorkScheduler::new();
  let default_pool = Arc::new(ThreadPoolExecutorFactory::default_dispatcher());
  let hierarchy_pool = Arc::new(ThreadPoolExecutorFactory::default_dispatcher());
  let interceptor = Arc::new(HierarchyInterceptor { cache: Arc::clone(&cache) });
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, default_pool, Throughput::new(5))
    .with_executor(HIERARCHY_DISPATCHER, hierarchy_pool, Throughput::new(5))
    .with_interceptor(HIERARCHY_DISPATCHER, interceptor);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::new("Silent", Props::new(|| SilentLogger))]))
    .with_setup(SchedulerSetup::new({
      let scheduler = Arc::clone(&scheduler);
      move || Arc::clone(&scheduler) as Arc<dyn Scheduler>
    }));

  let system = ActorSystem::with_setup(SYSTEM_NAME, Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Off);
  let mut kit = TestKit::new(system);

  let test_actor = kit.test_actor();
  let fsm = kit
    .system_mut()
    .actor_of_named(
      Props::new({
        let test_actor = test_actor.clone();
        let cache = Arc::clone(&cache);
        move || StressTest::new(test_actor.clone(), TREE_SIZE, TREE_BREADTH, Arc::clone(&cache))
      }),
      "stressTest",
    )
    .expect("spawn stressTest");

  fsm.tell(InitMsg, test_actor);

  let deadline = std::time::Instant::now() + kit.test_kit_settings().dilated(Duration::from_secs(110));
  let stall_limit = kit.test_kit_settings().dilated(Duration::from_secs(15));
  let mut last_work = 0usize;
  let mut last_progress = std::time::Instant::now();
  while !cache.finished.load(Ordering::Acquire) {
    if !scheduler.advance_next() {
      scheduler.wait_for_pending(Duration::from_millis(2));
    }
    let work = cache.work_done.load(Ordering::Relaxed);
    if work != last_work {
      last_work = work;
      last_progress = std::time::Instant::now();
    } else if last_progress.elapsed() > stall_limit {
      panic!(
        "stressTest stalled for 15s: work_done={work}, phase={}, ping={}, idle={}, suspends={}, resumes={}",
        cache.phase_code.load(Ordering::Relaxed),
        cache.ping_count.load(Ordering::Relaxed),
        cache.idle_count.load(Ordering::Relaxed),
        cache.suspend_events.load(Ordering::Relaxed),
        cache.resume_events.load(Ordering::Relaxed),
      );
    }
    assert!(
      std::time::Instant::now() < deadline,
      "stressTest timed out: work_done={work}, phase={}, ping={}, idle={}, suspends={}, resumes={}",
      cache.phase_code.load(Ordering::Relaxed),
      cache.ping_count.load(Ordering::Relaxed),
      cache.idle_count.load(Ordering::Relaxed),
      cache.suspend_events.load(Ordering::Relaxed),
      cache.resume_events.load(Ordering::Relaxed),
    );
  }
  let result = kit
    .receive_while(
      ReceiveWhile::new().max(kit.test_kit_settings().dilated(Duration::from_secs(5))).messages(1),
      |msg| Some(msg.clone()),
    )
    .into_iter()
    .next()
    .expect("result message from stressTest");

  let text = result
    .downcast_ref::<&str>()
    .map(|s| (*s).to_string())
    .or_else(|| result.downcast_ref::<String>().cloned())
    .unwrap_or_else(|| format!("{result:?}"));
  assert_eq!(text, "stressTestSuccessful", "stressTest failed: {text}");
  kit.expect_msg(&"stressTestStopped");
  assert!(cache.suspend_events.load(Ordering::Relaxed) > 0, "expected dispatcher suspend callbacks");
  assert!(cache.resume_events.load(Ordering::Relaxed) > 0, "expected dispatcher resume callbacks");
  kit.shutdown();
}
