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

//! What a fatal error leaves of the system: the work that waits for `/user`
//! runs before the end, and the end runs every `post_stop` and termination
//! callback (#2611, #2612, #2639). A panic that a thread outside the system gets
//! from an actor of the calling-thread dispatcher ends nothing (#2658).

use super::pooled_ticket_test::HeldPool;
use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use crate::kernel::tests::{CondvarSignal, StdLockFactory};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use std::panic::{self, AssertUnwindSafe};
use std::sync::OnceLock;

pub(super) const CALLING_THREAD: &str = "calling-thread";

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// A system without a failure catcher, so that a panic leaves its run as a fatal
/// error leaves Pekko's. Its default dispatcher runs on `pool`, or by hand.
fn executor_without_catcher(name: &str, pool: Option<&HeldPool>) -> Arc<Executor> {
  executor_with(name, on_held_pool(pool), Arc::new(StdLockFactory), SupervisorStrategy::default_strategy())
}

fn on_held_pool(pool: Option<&HeldPool>) -> Option<Arc<dyn DispatcherExecutorFactory>> {
  pool.map(|pool| Arc::new(pool.clone()) as Arc<dyn DispatcherExecutorFactory>)
}

/// [`executor_without_catcher`] with `locks`, whose `/user` applies `strategy`.
pub(super) fn executor_with(
  name: &str,
  pool: Option<Arc<dyn DispatcherExecutorFactory>>,
  locks: Arc<dyn LockFactory>,
  strategy: SupervisorStrategy,
) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(locks);
  let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
  let mut dispatchers = Dispatchers::new(vec![calling_thread]);
  if let Some(pool) = pool {
    dispatchers = dispatchers.with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  }
  let boundary: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
  let setup = ActorSystemSetup::empty()
    .with_setup(prerequisites)
    .with_setup(dispatchers)
    .with_setup(GuardianSupervisorStrategy::new(move || strategy.clone()));
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let parts = SystemParts::new(name, &boundary, &setup, None);
  let executor = Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(SystemProvider::local(root), boundary, parts, None, fatal, &setup, None, own.clone(), None)
  });
  executor.start_guardians();
  executor
}

// #2611: Messages waiting at the shard boundary for `/user` when a hand-driven
// system ends via `stop(&user)` or `terminate()`, or sent from `post_stop` of
// the last child of `/user`, must reach a `DeadLetter` subscriber below
// `/system`.
#[test]
fn hand_driven_user_boundary_messages_reach_system_dead_letter_subscriber() {
  use crate::kernel::actor::actor_system::ActorSystem;
  use crate::kernel::actor::dead_letter::DeadLetter;
  use crate::kernel::actor::supervision::FailureCause;
  use crate::kernel::event::EventClass;

  struct DeadLetterCounter(Arc<AtomicUsize>);
  impl Actor for DeadLetterCounter {
    fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.downcast_ref::<DeadLetter>().is_some() {
        self.0.fetch_add(1, Ordering::AcqRel);
      }
      Ok(())
    }
  }

  for use_terminate in [false, true] {
    for count in [1usize, 2, 3, 5] {
      let mut system =
        ActorSystem::with_setup("UserBoundaryDeadLetters", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
      let seen = Arc::new(AtomicUsize::new(0));
      let seen_actor = Arc::clone(&seen);
      let sub =
        system.system_actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&seen_actor))), "dl-sub").unwrap();
      system.event_stream().subscribe(Some(sub), EventClass::of::<DeadLetter>());
      system.run_until_idle();
      let user = system.guardian();
      for i in 0..count {
        user.tell(i, user.no_sender());
      }
      if use_terminate {
        drop(system.terminate());
      } else {
        system.stop(&user);
      }
      system.run_until_idle();
      assert!(
        system.when_terminated().is_completed(),
        "system terminated (use_terminate={use_terminate}, count={count})"
      );
      assert_eq!(
        seen.load(Ordering::Acquire),
        count,
        "subscriber below /system must see all {count} DeadLetters (use_terminate={use_terminate})"
      );
    }
  }

  // Case 3: Last child of `/user` sends messages to `/user` from `post_stop`.
  struct PostStopSender {
    user: ActorRef,
    count: usize,
  }
  impl Actor for PostStopSender {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      for i in 0..self.count {
        self.user.tell(i, self.user.no_sender());
      }
      Ok(())
    }
  }
  let mut system =
    ActorSystem::with_setup("UserPostStopDeadLetters", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let seen = Arc::new(AtomicUsize::new(0));
  let seen_actor = Arc::clone(&seen);
  let user = system.guardian();
  let sub = system.system_actor_of(Props::new(move || DeadLetterCounter(Arc::clone(&seen_actor))), "dl-sub").unwrap();
  system.event_stream().subscribe(Some(sub), EventClass::of::<DeadLetter>());
  let _child = system.actor_of(Props::new(move || PostStopSender { user: user.clone(), count: 3 }));
  system.run_until_idle();
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(seen.load(Ordering::Acquire), 3, "subscriber below /system must see DeadLetters sent from post_stop");

  // Case 4: Failure waiting for `/user` when `terminate()` is requested runs
  // `/user`'s supervision decision before `/user` stops.
  struct RestartCountingFailingActor {
    restarts: Arc<AtomicUsize>,
  }
  impl Actor for RestartCountingFailingActor {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Err(ActorError::message("boom"))
    }
    fn pre_restart(
      &mut self,
      _: &mut ActorContext<'_>,
      _: &FailureCause,
      _: Option<&Message>,
    ) -> Result<(), ActorError> {
      self.restarts.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }
  let restarts = Arc::new(AtomicUsize::new(0));
  let restarts_actor = Arc::clone(&restarts);
  let mut system =
    ActorSystem::with_setup("UserFailureBeforeTerminate", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let child =
    system.actor_of(Props::new(move || RestartCountingFailingActor { restarts: Arc::clone(&restarts_actor) }));
  system.run_until_idle();
  child.tell("fail", child.no_sender());
  assert!(system.run_one());
  drop(system.terminate());
  system.run_until_idle();
  assert!(system.when_terminated().is_completed());
  assert_eq!(restarts.load(Ordering::Acquire), 1, "/user must decide queued failure before stopping");

  // Case 5: Continuously filled boundary still ends without waiting forever.
  let mut system =
    ActorSystem::with_setup("UserBoundaryFlood", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty());
  let flood_user = system.guardian();
  let flood_stop = Arc::new(AtomicBool::new(false));
  let flood_flag = Arc::clone(&flood_stop);
  let flood = thread::spawn(move || {
    while !flood_flag.load(Ordering::Acquire) {
      flood_user.tell("flood", flood_user.no_sender());
      thread::yield_now();
    }
  });
  drop(system.terminate());
  let mut steps = 0usize;
  while !system.when_terminated().is_completed() && steps < 2_000 {
    let _ = system.run_one();
    steps += 1;
  }
  flood_stop.store(true, Ordering::Release);
  flood.join().expect("flood thread stops");
  assert!(system.when_terminated().is_completed(), "system must terminate even under continuous boundary sends");
}

// Here the fatal error comes from the `Drop` of an actor.
#[test]
fn a_fatal_drop_ends_the_system_and_runs_the_termination_callback_once() {
  struct PanicOnDrop;
  impl Actor for PanicOnDrop {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }
  impl Drop for PanicOnDrop {
    fn drop(&mut self) {
      panic!("fatal drop");
    }
  }
  let executor = executor_without_catcher("FatalRunEndCallbacks", None);
  let callbacks = Arc::new(AtomicUsize::new(0));
  let cb = Arc::clone(&callbacks);
  Executor::register_on_termination(&executor, move || {
    cb.fetch_add(1, Ordering::AcqRel);
  })
  .expect("callback registered");
  let actor = executor.try_spawn_user(Props::new(|| PanicOnDrop), None).unwrap();
  executor.run_until_idle();
  Executor::lend(&executor, |e| e.stop(&actor));
  let _ = panic::catch_unwind(AssertUnwindSafe(|| {
    Executor::drain(&executor, |e| e.run_until_idle());
  }));
  executor.run_until_idle();
  assert!(executor.is_terminated(), "system terminated after fatal drop");
  assert_eq!(callbacks.load(Ordering::Acquire), 1, "termination callback must run exactly once");
}

/// A second child of `/user` fails while the decider raises a fatal error for the
/// first. `/user` still decides it before it stops, as a `Failed` that waits comes
/// before the `Terminate` (`Mailbox.scala:262-272,305-319`). What the run has
/// already taken together with the first is lost, in Pekko too: `systemDrain`
/// empties the queue into a local list.
fn a_fatal_error_skips_no_waiting_failure(name: &str, pool: Option<&HeldPool>) {
  struct Failing(Arc<AtomicUsize>);
  impl Actor for Failing {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Err(ActorError::message("a failure on purpose"))
    }
  }
  struct Witness(Arc<AtomicUsize>);
  impl Actor for Witness {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      Ok(())
    }
    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.0.fetch_add(1, Ordering::SeqCst);
      Ok(())
    }
  }

  let asked = Arc::new(AtomicUsize::new(0));
  let decided = Arc::new(AtomicUsize::new(0));
  let failed = Arc::new(AtomicUsize::new(0));
  let (asks, decides, failures) = (Arc::clone(&asked), Arc::clone(&decided), Arc::clone(&failed));
  let started = Arc::new(OnceLock::<(Weak<Executor>, ActorRef)>::new());
  let (of_decider, held) = (Arc::clone(&started), pool.cloned());
  let strategy = SupervisorStrategy::default_strategy().with_decider(move |_, _| {
    if asks.fetch_add(1, Ordering::SeqCst) == 0 {
      let (system, second) = of_decider.get().expect("the system has started");
      let system = system.upgrade().expect("the system is there");
      second.tell("fail", second.no_sender());
      thread::scope(|scope| {
        scope.spawn(|| {
          while failures.load(Ordering::SeqCst) < 2 {
            match &held {
              | Some(pool) => pool.run_next(),
              | None => Executor::lend(&system, |e| e.run_one()),
            };
          }
        });
      });
      panic!("a fatal error of the decider on purpose");
    }
    decides.fetch_add(1, Ordering::SeqCst);
    Directive::Restart
  });
  let executor = executor_with(name, on_held_pool(pool), Arc::new(StdLockFactory), strategy);
  let drive = || match pool {
    | Some(pool) => pool.run_next(),
    | None => Executor::lend(&executor, |e| e.run_one()),
  };
  let post_stops = Arc::new(AtomicUsize::new(0));
  let stops = Arc::clone(&post_stops);
  executor.try_spawn_user(Props::new(move || Witness(Arc::clone(&stops))), None).unwrap();
  let callbacks = Arc::new(AtomicUsize::new(0));
  let calls = Arc::clone(&callbacks);
  Executor::register_on_termination(&executor, move || {
    calls.fetch_add(1, Ordering::SeqCst);
  })
  .expect("the callback is registered");
  let [first, second] = [(); 2].map(|()| {
    let failures = Arc::clone(&failed);
    executor.try_spawn_user(Props::new(move || Failing(Arc::clone(&failures))), None).unwrap()
  });
  for _ in 0..32 {
    drive();
  }
  assert!(started.set((Arc::downgrade(&executor), second)).is_ok(), "the system starts once");
  first.tell("fail", first.no_sender());
  let raised = (0..32).any(|_| panic::catch_unwind(AssertUnwindSafe(drive)).is_err());
  assert!(raised, "the first decision raises the error");
  assert_eq!(failed.load(Ordering::SeqCst), 2, "the second child has failed before the error");
  for _ in 0..32 {
    drive();
  }
  assert_eq!(asked.load(Ordering::SeqCst), 2, "`/user` takes each failure once");
  assert_eq!(decided.load(Ordering::SeqCst), 1, "`/user` decides the second");
  assert!(executor.is_terminated(), "the fatal error ends the system");
  assert_eq!(post_stops.load(Ordering::SeqCst), 1, "the other actor runs `post_stop`");
  assert_eq!(callbacks.load(Ordering::SeqCst), 1, "the termination callback runs");
}

#[test]
fn a_fatal_error_of_a_callers_drive_skips_no_waiting_failure() {
  a_fatal_error_skips_no_waiting_failure("FatalDriveFailures", None);
}

#[test]
fn a_fatal_error_of_a_ticket_skips_no_waiting_failure() {
  a_fatal_error_skips_no_waiting_failure("FatalTicketFailures", Some(&HeldPool::default()));
}

// #2658: A panic leaving a calling-thread run on the thread of an external
// sender must release the actor's `ctdLock`, return the panic to the sender,
// and leave the system open (`CallingThreadDispatcher.scala:258-338`,
// `ActorSystem.scala:875-898,926-927`). When the sender is itself an actor
// inside a system run, the system still terminates fatally.
#[test]
fn calling_thread_sender_panic_leaves_system_open_and_releases_lock() {
  // 1. External sender on a system without a failure catcher: panic reaches
  // the sender, lock is released, and the system stays open.
  let executor = executor_without_catcher("CallingThreadSenderPanic", None);

  struct PanicOnce {
    should_panic: Arc<AtomicBool>,
    received: Arc<AtomicUsize>,
  }
  impl Actor for PanicOnce {
    fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
      assert!(!self.should_panic.swap(false, Ordering::AcqRel), "calling-thread sender panic");
      self.received.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }

  let should_panic = Arc::new(AtomicBool::new(true));
  let received = Arc::new(AtomicUsize::new(0));
  let actor = executor
    .try_spawn_user(
      Props::new({
        let should_panic = Arc::clone(&should_panic);
        let received = Arc::clone(&received);
        move || PanicOnce { should_panic: Arc::clone(&should_panic), received: Arc::clone(&received) }
      })
      .with_dispatcher(CALLING_THREAD),
      None,
    )
    .unwrap();
  executor.run_until_idle();

  let panicked = panic::catch_unwind(AssertUnwindSafe(|| {
    actor.tell("boom", actor.no_sender());
  }));
  assert!(panicked.is_err(), "panic must reach the external sender");
  assert!(!executor.is_terminated(), "system must stay open after external sender panic");

  // Another thread can immediately send to the same actor (ctdLock was released).
  let actor_other = actor.clone();
  thread::spawn(move || {
    actor_other.tell("after", actor_other.no_sender());
  })
  .join()
  .expect("ctdLock must be released before panic reaches sender");
  assert_eq!(received.load(Ordering::Acquire), 1, "actor continues serving after external sender panic");

  // 2. Sender is itself an actor inside a system run: system still terminates fatally.
  struct ForwardingSender(ActorRef);
  impl Actor for ForwardingSender {
    fn receive(&mut self, _: &mut ActorContext<'_>, msg: Message) -> Result<(), ActorError> {
      self.0.tell(msg, self.0.no_sender());
      Ok(())
    }
  }
  should_panic.store(true, Ordering::Release);
  let sender_actor = executor.try_spawn_user(Props::new(move || ForwardingSender(actor.clone())), None).unwrap();
  executor.run_until_idle();
  sender_actor.tell("trigger", sender_actor.no_sender());
  let _ = panic::catch_unwind(AssertUnwindSafe(|| {
    Executor::drain(&executor, |e| e.run_until_idle());
  }));
  executor.run_until_idle();
  assert!(executor.is_terminated(), "fatal panic inside a system run must still terminate the system");
}

/// Fails on each message, and ends its own system while it stops.
struct EndsItsSystem(Weak<SharedTables>);

impl Actor for EndsItsSystem {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    panic!("receive fails")
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    if let Some(shared) = self.0.upgrade() {
      shared.force_release();
    }
    Ok(())
  }
}

// #3870: `finishTerminate` closes the mailbox before it tells the watchers
// (`dungeon/FaultHandling.scala:247-276`), so a watcher that asks finds that the
// actor has ended, also when a forced end came before.
#[test]
fn a_watcher_told_after_a_forced_end_finds_that_the_actor_has_ended() {
  let executor = executor_without_catcher("ToldAfterForcedEnd", None);
  let system = Arc::downgrade(&executor.shared_arc());
  let actor = executor.try_spawn_user(Props::new(move || EndsItsSystem(system.clone())), None).unwrap();
  let shared = executor.shared_arc();
  let answers = Arc::new(Mutex::new(Vec::new()));
  let heard = Arc::clone(&answers);
  let asked = Arc::downgrade(&shared);
  let other = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "Other")));
  let watcher = next_actor_ref(other.with_child("watcher"), Arc::new(FunctionBoundary::ignoring())).with_system_route(
    Arc::new(move |message, _| {
      if let SystemMessage::DeathWatchNotification { actor, .. } = message {
        heard.lock().unwrap().push(asked.upgrade().unwrap().is_live(&actor));
      }
    }),
  );
  shared.send_system_message(&actor, SystemMessage::Watch { watchee: actor.clone(), watcher });
  executor.run_until_idle();
  assert!(shared.is_live(&actor));

  executor.stop(&actor);
  executor.run_until_idle();

  assert_eq!(*answers.lock().unwrap(), [false], "the watcher is told once, of an actor that has ended");
  assert!(!shared.is_live(&actor));
}

/// Has its own start given up while it receives, and notes whether it lives then.
struct IsGivenUp(Weak<SharedTables>, Arc<Mutex<Vec<bool>>>);

impl Actor for IsGivenUp {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    let shared = self.0.upgrade().unwrap();
    let own = ctx.self_ref();
    shared.abort_rejected_router_head(&own, None, None);
    self.1.lock().unwrap().push(shared.is_live(&own));
    Ok(())
  }
}

// #3870: a start that is given up tells the watchers. The mailbox of the actor may
// have started, so a run may have the actor, which stays ended all the same.
#[test]
fn an_actor_whose_start_is_given_up_in_a_run_stays_ended() {
  let executor = executor_without_catcher("GivenUpInARun", None);
  let shared = executor.shared_arc();
  let answers = Arc::new(Mutex::new(Vec::new()));
  let (system, noted) = (Arc::downgrade(&shared), Arc::clone(&answers));
  let actor = executor.try_spawn_user(Props::new(move || IsGivenUp(system.clone(), Arc::clone(&noted))), None).unwrap();
  let (asked, told) = (Arc::downgrade(&shared), Arc::clone(&answers));
  executor.on_termination(move |ended| told.lock().unwrap().push(asked.upgrade().unwrap().is_live(ended)));
  executor.run_until_idle();
  assert!(shared.is_live(&actor));

  actor.tell("go", actor.no_sender());
  executor.run_until_idle();

  assert_eq!(*answers.lock().unwrap(), [false, false], "when the end is told, and later in the same frame");
  assert!(!shared.is_live(&actor));
}

// #3870: a direct call that unwinds puts the actor back. An actor that was lost
// would be cut off in a run that never ends.
#[cfg(feature = "test-support")]
#[test]
fn a_direct_call_that_unwinds_leaves_an_actor_that_a_forced_end_ends() {
  let executor = executor_without_catcher("UnwindingDirectCall", None);
  let actor = executor.try_spawn_user(Props::new(|| EndsItsSystem(Weak::new())), None).unwrap();
  executor.run_until_idle();
  let shared = executor.shared_arc();

  let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
    shared.receive_directly(&actor, DropOneByOne(Some(Message::new("go"))), shared.dead_letters())
  }));
  assert!(unwound.is_err(), "nothing catches the failure");
  shared.force_release();

  assert!(!shared.is_live(&actor));
}
