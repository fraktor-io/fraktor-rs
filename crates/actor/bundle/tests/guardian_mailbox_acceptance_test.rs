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

/// Creating a top-level actor right before `terminate()` runs constructor,
/// `pre_start`, and `post_stop` in order on both caller-driven and pooled hosts
/// (#2446, Pekko `ActorRefProvider.scala:320-378`).
#[test]
fn actor_created_right_before_terminate_runs_lifecycle_hooks_in_order() {
  for pooled in [false, true] {
    let events = Arc::new(Mutex::new(Vec::new()));
    let shutdown =
      CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..CoordinatedShutdownConfig::default() };
    let mut setup = ActorSystemSetup::empty()
      .with_setup(LoggingSettings::defaults().with_stdout_log_level(LogLevel::Off))
      .with_setup(CoordinatedShutdownSettings::try_from(shutdown).unwrap());
    if pooled {
      let one = NonZeroUsize::new(1).unwrap();
      let dispatchers = Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5))
        .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(ThreadPoolExecutorFactory::new(one)), Throughput::new(5));
      setup = setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    }
    let mut system = ActorSystem::with_setup("CreateBeforeTerminate", Arc::new(ChannelBoundary::new()), setup);
    let events_for_props = Arc::clone(&events);
    let _actor = system.actor_of(Props::new(move || {
      events_for_props.lock().unwrap().push("new");
      LifecycleOrderActor { events: Arc::clone(&events_for_props) }
    }));
    let end = system.terminate_and_run();
    assert!(end.is_completed(), "pooled={pooled}: system must terminate");
    assert_eq!(
      *events.lock().unwrap(),
      vec!["new", "pre_start", "post_stop"],
      "pooled={pooled}: constructor -> pre_start -> post_stop must run in order"
    );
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

/// System messages (`Terminate` / `Watch`) overtake queued ordinary messages at
/// `/user` and `/system` guardians (`Mailbox.scala:226-295`).
#[test]
fn system_messages_overtake_ordinary_messages_at_guardians() {
  let mut system = ActorSystem::new("GuardianSystemOvertake", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  let system_guardian = system.system_guardian();
  let (identities_tx, identities_rx) = mpsc::channel();
  let probe = system.function_ref("probe", move |_, msg: Message| {
    if let Some(id) = msg.downcast_ref::<ActorIdentity>() {
      let _ = identities_tx.send(id.actor_ref().is_some());
    }
  });

  // Queue ordinary `Identify` messages on `/system`, then enqueue a system `Terminate` before driving.
  system_guardian.tell(Identify::new("first"), probe.clone());
  system_guardian.tell(Identify::new("second"), probe);
  system.stop(&system_guardian);
  system.run_until_idle();

  // `Terminate` must overtake the queued `Identify` messages so neither identity reply is sent.
  assert!(identities_rx.try_recv().is_err(), "Terminate must overtake queued ordinary Identify messages at /system");
  assert!(system.when_terminated().is_completed(), "stopping /system completes normal termination");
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
