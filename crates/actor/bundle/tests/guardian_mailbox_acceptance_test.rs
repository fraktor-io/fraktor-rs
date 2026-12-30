// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Acceptance and sibling-path horizontal-audit tests for Issue #2446 Stage 2:
//! guardians as real actors with mailboxes on `pekko.actor.internal-dispatcher`
//! (Apache Pekko v2.0.0 `ActorRefProvider.scala:320-378, 545-606`;
//! `Mailbox.scala:226-295`).

use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  mpsc, Arc, Condvar, Mutex, Weak,
};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{
      configuration::LoggingSettings,
      coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
      ActorSystem,
    },
    logging::LogLevel,
    setup::ActorSystemSetup,
    supervision::{ActorError, FailureCause},
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    Actor, ActorContext, ActorIdentity, Identify, Kill, PoisonPill, Props,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const WORKER_DISPATCHER: &str = "worker-dispatcher";

fn timeout() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(5))
}

struct Latch {
  open: Mutex<bool>,
  cv: Condvar,
}

impl Latch {
  fn new() -> Self {
    Self { open: Mutex::new(false), cv: Condvar::new() }
  }

  fn wait(&self) {
    let mut open = self.open.lock().unwrap();
    while !*open {
      open = self.cv.wait(open).unwrap();
    }
  }

  fn release(&self) {
    *self.open.lock().unwrap() = true;
    self.cv.notify_all();
  }
}

struct BlockerActor {
  entered: mpsc::Sender<ThreadId>,
  latch: Arc<Latch>,
}

impl Actor for BlockerActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    let _ = self.entered.send(thread::current().id());
    self.latch.wait();
    Ok(())
  }
}

struct SupervisedWorker {
  starts: Arc<AtomicUsize>,
  restarts: Arc<AtomicUsize>,
  stopped: mpsc::Sender<()>,
  restarted: mpsc::Sender<()>,
}

impl Actor for SupervisedWorker {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.starts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn post_restart(&mut self, _ctx: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.fetch_add(1, Ordering::SeqCst);
    let _ = self.restarted.send(());
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let _ = self.stopped.send(());
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
    if msg.downcast_ref::<&str>() == Some(&"fail") {
      return Err(ActorError::message("expected failure on worker dispatcher"));
    }
    Ok(())
  }
}

/// While every thread of `pekko.actor.default-dispatcher` is blocked on a latch,
/// top-level actors on a separate dispatcher can still be created, restarted by
/// `/user` on failure, and stopped by `ActorSystem::stop` because `/user` runs
/// on `pekko.actor.internal-dispatcher` (#2446, `ActorRefProvider.scala:320-378`).
#[test]
fn blocked_default_dispatcher_still_creates_supervises_and_stops_top_level_actors() {
  let one = NonZeroUsize::new(1).unwrap();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5))
    .with_executor(WORKER_DISPATCHER, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5));
  let shutdown =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown).unwrap());
  let mut system = ActorSystem::with_setup("BlockedDefaultDispatcher2446", Arc::new(ChannelBoundary::new()), setup);

  let (entered_tx, entered_rx) = mpsc::channel();
  let latch = Arc::new(Latch::new());
  let latch_for_actor = Arc::clone(&latch);
  let blocker = system
    .actor_of(Props::new(move || BlockerActor { entered: entered_tx.clone(), latch: Arc::clone(&latch_for_actor) }));
  blocker.tell("block", system.dead_letters());
  let _default_tid = entered_rx.recv_timeout(timeout()).expect("blocker must occupy default dispatcher");

  // 1. Spawn a top-level actor on a 3rd dispatcher while default-dispatcher is completely blocked.
  let starts = Arc::new(AtomicUsize::new(0));
  let restarts = Arc::new(AtomicUsize::new(0));
  let (restarted_tx, restarted_rx) = mpsc::channel();
  let (stopped_tx, stopped_rx) = mpsc::channel();
  let worker = system.actor_of(
    Props::new({
      let starts = Arc::clone(&starts);
      let restarts = Arc::clone(&restarts);
      move || SupervisedWorker {
        starts: Arc::clone(&starts),
        restarts: Arc::clone(&restarts),
        stopped: stopped_tx.clone(),
        restarted: restarted_tx.clone(),
      }
    })
    .with_dispatcher(WORKER_DISPATCHER),
  );

  // 2. Fail the top-level actor: `/user` must restart it without unblocking default-dispatcher.
  worker.tell("fail", system.dead_letters());
  restarted_rx
    .recv_timeout(timeout())
    .expect("/user on internal-dispatcher must restart top-level actor while default-dispatcher is blocked");
  assert_eq!(restarts.load(Ordering::SeqCst), 1);

  // 3. Stop the top-level actor via `ActorSystem::stop` while default-dispatcher is still blocked.
  system.stop(&worker);
  stopped_rx
    .recv_timeout(timeout())
    .expect("ActorSystem::stop must stop top-level actor while default-dispatcher is blocked");

  // Release default-dispatcher so normal system termination can complete cleanly.
  latch.release();
  let terminated = system.terminate();
  let deadline = Instant::now() + timeout();
  while !terminated.is_completed() && Instant::now() < deadline {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
  assert!(terminated.is_completed(), "system must terminate once default dispatcher is unblocked");
}

struct LifecycleOrderActor {
  events: Arc<Mutex<Vec<&'static str>>>,
}

impl Actor for LifecycleOrderActor {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.events.lock().unwrap().push("pre_start");
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.events.lock().unwrap().push("post_stop");
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The setup of a system on pools of `threads` threads each, or of one that its caller
/// drives, without the coordinated shutdown and without log output.
fn quiet_setup(threads: Option<usize>) -> ActorSystemSetup {
  let shutdown =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown).unwrap());
  let Some(threads) = threads.and_then(NonZeroUsize::new) else {
    return setup;
  };
  let pool = || Arc::new(ThreadPoolExecutorFactory::new(threads));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool(), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, pool(), Throughput::new(5));
  setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}

/// `actor_of` right before `terminate()` creates the actor every time. The start of the
/// child is a system message at `/user`, and so is the end, so `/user` starts the child
/// before it stops it (`ActorRefProvider.scala:585-591`, `dungeon/Children.scala:351`,
/// `Mailbox.scala:226-295`). 200 systems in a row on each host, because on a pool the
/// caller races with the threads that run `/user` and the child.
#[test]
fn actor_created_right_before_terminate_runs_its_hooks_in_200_of_200_systems() {
  for threads in [None, Some(1), Some(8)] {
    let complete = (0..200)
      .filter(|_| {
        let events = Arc::new(Mutex::new(Vec::new()));
        let mut system =
          ActorSystem::with_setup("CreateBeforeTerminate", Arc::new(ChannelBoundary::new()), quiet_setup(threads));
        let created = Arc::clone(&events);
        system.actor_of(Props::new(move || {
          created.lock().unwrap().push("new");
          LifecycleOrderActor { events: Arc::clone(&created) }
        }));
        let end = system.terminate_and_run();
        assert!(end.is_completed(), "threads={threads:?}: the system must terminate");
        let events = events.lock().unwrap();
        *events == ["new", "pre_start", "post_stop"]
      })
      .count();
    assert_eq!(complete, 200, "threads={threads:?}: constructor, pre_start and post_stop must run in this order");
  }
}

struct ThreadRecorderActor(mpsc::Sender<ThreadId>);

impl Actor for ThreadRecorderActor {
  fn pre_start(&mut self, _ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let _ = self.0.send(thread::current().id());
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct CustomGuardianSpawner {
  guardian_tx: mpsc::Sender<ThreadId>,
  default_tx: mpsc::Sender<ThreadId>,
  internal_tx: mpsc::Sender<ThreadId>,
}

impl Actor for CustomGuardianSpawner {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let _ = self.guardian_tx.send(thread::current().id());
    let default_tx = self.default_tx.clone();
    let _ = ctx.actor_of(Props::new(move || ThreadRecorderActor(default_tx.clone())), "default-child");
    let internal_tx = self.internal_tx.clone();
    let _ = ctx.actor_of(
      Props::new(move || ThreadRecorderActor(internal_tx.clone())).with_dispatcher(INTERNAL_DISPATCHER_ID),
      "internal-child",
    );
    Ok(())
  }

  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Custom `/user` guardian runs on `pekko.actor.default-dispatcher` (or its
/// `Props` dispatcher), distinct from `pekko.actor.internal-dispatcher` where
/// `/system` and `/` run (`ActorRefProvider.scala:320-378`).
#[test]
fn custom_user_guardian_runs_on_default_dispatcher_distinct_from_internal_dispatcher() {
  let one = NonZeroUsize::new(1).unwrap();
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5));
  let shutdown =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown).unwrap());

  let (guardian_tx, guardian_rx) = mpsc::channel();
  let (default_tx, default_rx) = mpsc::channel();
  let (internal_tx, internal_rx) = mpsc::channel();
  let mut system = ActorSystem::with_guardian(
    "CustomGuardianDispatcher",
    Arc::new(ChannelBoundary::new()),
    setup,
    Props::new(move || CustomGuardianSpawner {
      guardian_tx: guardian_tx.clone(),
      default_tx: default_tx.clone(),
      internal_tx: internal_tx.clone(),
    }),
  );
  let guardian_tid = guardian_rx.recv_timeout(timeout()).expect("custom /user guardian started");
  let default_tid = default_rx.recv_timeout(timeout()).expect("default-dispatcher child started");
  let internal_tid = internal_rx.recv_timeout(timeout()).expect("internal-dispatcher child started");

  assert_eq!(guardian_tid, default_tid, "custom /user guardian runs on default-dispatcher");
  assert_ne!(guardian_tid, internal_tid, "custom /user guardian is separate from internal-dispatcher");

  let end = system.terminate_and_run();
  assert!(end.is_completed());
}

/// A guardian handles the `Terminate` that waits in its mailbox before the ordinary
/// messages that came first (`Mailbox.scala:226-240, 268-295`), whether its caller drives
/// the system or a pool runs the guardian.
#[test]
fn system_messages_overtake_ordinary_messages_at_user_and_system() {
  type Guardian = fn(&ActorSystem) -> ActorRef;
  let guardians: [(&str, Guardian); 2] =
    [("/user", |system| system.guardian()), ("/system", |system| system.system_guardian())];
  for (path, guardian) in guardians {
    for threads in [None, Some(1)] {
      for stops in [false, true] {
        let answers = answers_of_a_held_guardian(threads, guardian, stops);
        let expected = if stops { 0 } else { 2 };
        assert_eq!(answers, expected, "{path}, threads={threads:?}, stops={stops}");
      }
    }
  }
}

/// Sends two `Identify` to a guardian that cannot run yet, stops it if `stops`, and lets
/// it go on. Returns how many it answered. Without the stop it answers both, so a count of
/// zero is the work of the overtaking `Terminate`.
fn answers_of_a_held_guardian(threads: Option<usize>, guardian: fn(&ActorSystem) -> ActorRef, stops: bool) -> usize {
  let mut system =
    ActorSystem::with_setup("GuardianSystemOvertake", Arc::new(ChannelBoundary::new()), quiet_setup(threads));
  system.run_until_idle();
  let (answers_tx, answers) = mpsc::channel();
  // An `Identify` that a stopped guardian left behind gets an empty answer from the dead
  // letters (`ActorRef.scala:672-674`).
  let probe = system.function_ref("probe", move |_, msg: Message| {
    if msg.downcast_ref::<ActorIdentity>().is_some_and(|identity| identity.actor_ref().is_some()) {
      let _ = answers_tx.send(());
    }
  });
  // The only thread of the internal dispatcher waits in the blocker. A system that its
  // caller drives runs nothing before `run_until_idle`.
  let latch = threads.map(|_| {
    let (latch, (entered_tx, entered)) = (Arc::new(Latch::new()), mpsc::channel());
    let held = Arc::clone(&latch);
    let blocker = Props::new(move || BlockerActor { entered: entered_tx.clone(), latch: Arc::clone(&held) });
    let blocker = system.actor_of(blocker.with_dispatcher(INTERNAL_DISPATCHER_ID));
    blocker.tell("block", system.dead_letters());
    entered.recv_timeout(timeout()).expect("the blocker holds the internal dispatcher");
    latch
  });

  let guardian = guardian(&system);
  guardian.tell(Identify::new("first"), probe.clone());
  guardian.tell(Identify::new("second"), probe);
  if stops {
    system.stop(&guardian);
  }
  if let Some(latch) = latch {
    latch.release();
  }
  if !stops {
    system.run_until_idle();
    return (0..2).filter(|_| answers.recv_timeout(timeout()).is_ok()).count();
  }
  let end = system.when_terminated();
  system.run_until_idle();
  let deadline = Instant::now() + timeout();
  while !end.is_completed() && Instant::now() < deadline {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  assert!(end.is_completed(), "the stop of a guardian ends the system");
  answers.try_iter().count()
}

struct PanickingPostStopGuardian(Arc<AtomicBool>);

impl Actor for PanickingPostStopGuardian {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.0.store(true, Ordering::SeqCst);
    panic!("custom /user guardian post_stop panic without failure catcher");
  }
}

/// Sibling-path horizontal audit (catcherless `post_stop` unwind):
/// Even when a custom `/user` guardian panics inside `post_stop` without a
/// `FailureCatcher`, `FinishTerminateCleanup` still notifies `/system` (which
/// watches `/user`) so the system terminates cleanly instead of hanging.
#[test]
fn catcherless_custom_user_guardian_post_stop_unwind_still_notifies_system_guardian() {
  let shutdown =
    CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown).unwrap());
  let post_stop_ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&post_stop_ran);
  let mut system = ActorSystem::with_guardian(
    "CatcherlessGuardianPostStop",
    Arc::new(ChannelBoundary::new()),
    setup,
    Props::new(move || PanickingPostStopGuardian(Arc::clone(&flag))),
  );
  system.run_until_idle();

  let end = system.terminate();
  let _ = catch_unwind(AssertUnwindSafe(|| {
    system.run_until_idle();
  }));
  assert!(post_stop_ran.load(Ordering::SeqCst), "custom /user post_stop must have run");

  // Driving remaining tasks must complete `/system` -> `/` -> `when_terminated` cleanly.
  system.run_until_idle();
  assert!(end.is_completed(), "system must terminate after custom /user post_stop panic");
}

/// Sibling-path horizontal audit (Arc cycle & deferred resource release):
/// Normal termination, termination-hook release, and root-guardian failure +
/// drop must all release captured resources without retaining `Arc` cycles.
#[test]
fn guardians_hooks_and_root_failure_drop_release_all_resources_without_cycles() {
  // 1. Normal termination with a registered SystemGuardian termination hook.
  let hook_token = Arc::new(());
  let weak_hook_token: Weak<()> = Arc::downgrade(&hook_token);
  {
    let mut system = ActorSystem::new("CycleAuditNormal", Arc::new(ChannelBoundary::new()));
    let sys_guardian = system.system_guardian();
    let reply_to = sys_guardian.clone();
    let hook_slot = Arc::new(Mutex::new(None));
    let hook_slot_for_fn = Arc::clone(&hook_slot);
    let hook = system.function_ref("hook", move |_, msg: Message| {
      let _keep = &hook_token;
      if msg.is::<TerminationHook>() {
        if let Some(self_ref) = hook_slot_for_fn.lock().unwrap().as_ref().cloned() {
          reply_to.tell(TerminationHookDone, self_ref);
        }
      }
    });
    *hook_slot.lock().unwrap() = Some(hook.clone());
    sys_guardian.tell(RegisterTerminationHook, hook);
    system.run_until_idle();

    let end = system.terminate_and_run();
    assert!(end.is_completed());
    hook_slot.lock().unwrap().take();
  }
  assert!(weak_hook_token.upgrade().is_none(), "normal termination must release SystemGuardian hook captures");

  // 2. Root guardian Kill failure + ActorSystem::drop must release resources without panicking.
  let child_token = Arc::new(());
  let weak_child_token: Weak<()> = Arc::downgrade(&child_token);
  let root_end = {
    let mut system = ActorSystem::new("CycleAuditRootFail", Arc::new(ChannelBoundary::new()));
    let _child = system.actor_of(Props::new(move || {
      struct HoldingActor(Arc<()>);
      impl Actor for HoldingActor {
        fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
          let _ = &self.0;
          Ok(())
        }
      }
      HoldingActor(Arc::clone(&child_token))
    }));
    system.run_until_idle();
    system.actor_selection_from_string("/").tell(Kill, system.dead_letters());
    system.run_until_idle();
    let end = system.when_terminated();
    assert!(!end.is_completed(), "root guardian Kill must leave when_terminated open");
    end
  };
  assert!(!root_end.is_completed(), "dropping an abandoned root-failed system keeps when_terminated open");
  assert!(weak_child_token.upgrade().is_none(), "abandoned root-failed system drop must release actor resources");

  // 3. Stopping custom /user via PoisonPill cleanly terminates and releases captures.
  let guardian_token = Arc::new(());
  let weak_guardian_token: Weak<()> = Arc::downgrade(&guardian_token);
  {
    let mut system = ActorSystem::with_guardian(
      "CycleAuditCustomStop",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty(),
      Props::new(move || {
        struct HoldingGuardian(Arc<()>);
        impl Actor for HoldingGuardian {
          fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
            let _ = &self.0;
            Ok(())
          }
        }
        HoldingGuardian(Arc::clone(&guardian_token))
      }),
    );
    system.run_until_idle();
    system.guardian().tell(PoisonPill, system.dead_letters());
    system.run_until_idle();
    assert!(system.when_terminated().is_completed());
  }
  assert!(weak_guardian_token.upgrade().is_none(), "custom /user guardian stop must release captures");
}
