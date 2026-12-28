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

//! The receptionist's first access through the public typed entries
//! (#2598): `Receptionist::get`, `ActorSystem::receptionist` and the view an
//! actor's context gives, on a host that can wait for a creation and on one
//! that cannot.

use std::sync::LazyLock;
use std::time::Instant;
use std::{
  cell::{Cell, RefCell},
  collections::{hash_map::RandomState, VecDeque},
  convert::Infallible,
  env,
  hash::{BuildHasher, Hasher},
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{self, Receiver, RecvTimeoutError, Sender},
    Arc, Barrier, Condvar, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_system::ActorSystem as ClassicSystem,
    deploy::{Deployer, DeploymentSection},
    extension::{Extension, ExtensionCreationTimeout, ExtensionError, ExtensionId, ExtensionPreparation},
    setup::ActorSystemSetup,
    ClassicActorSystemProvider,
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{define_execution_host, CompletionSignal, ExecutionHost, PanicPayload, WakeSignal};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::classic::ClassicActorSystemOps,
  behavior::Behaviors,
  context::ActorContext,
  props::Props,
  receptionist::{Receptionist, ReceptionistCommand},
};

const STEP_LIMIT: Duration = Duration::from_secs(4);
const INJECTED_PANIC: &str = "the receptionist's spawn panicked";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HostMode {
  Waitable,
  NoSignal,
}

const HOSTS: [HostMode; 2] = [HostMode::Waitable, HostMode::NoSignal];

static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);

thread_local! {
  static MODE: Cell<HostMode> = const { Cell::new(HostMode::Waitable) };
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
  static HOLD: RefCell<Option<Hold>> = const { RefCell::new(None) };
  static WAITING: RefCell<Option<Sender<()>>> = const { RefCell::new(None) };
  static NESTED: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

/// Stops the first spawn its thread makes until the test releases it, and
/// then lets that spawn panic when `panics` is set.
struct Hold {
  entered: Sender<()>,
  release: Receiver<()>,
  panics: bool,
}

fn hold(panics: bool) -> (Hold, Receiver<()>, Sender<()>) {
  let (entered, entering) = mpsc::channel();
  let (release, released) = mpsc::channel();
  (Hold { entered, release: released, panics }, entering, release)
}

struct Latch {
  done: Mutex<bool>,
  wake: Condvar,
  waiting: Option<Sender<()>>,
}

impl Latch {
  fn new() -> Self {
    Self { done: Mutex::new(false), wake: Condvar::new(), waiting: WAITING.with(|slot| slot.borrow_mut().take()) }
  }

  fn report_wait(&self) {
    if let Some(waiting) = &self.waiting {
      waiting.send(()).ok();
    }
  }
}

impl WakeSignal for Latch {
  fn notify(&self) {
    *self.done.lock().unwrap() = true;
    self.wake.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    self.report_wait();
    let done = self.done.lock().unwrap();
    *self.wake.wait_timeout_while(done, max, |done| !*done).unwrap().0
  }
}

impl CompletionSignal for Latch {
  fn notify(&self) {
    WakeSignal::notify(self);
  }

  fn wait(&self) {
    self.report_wait();
    drop(self.wake.wait_while(self.done.lock().unwrap(), |done| !*done).unwrap());
  }
}

struct Host;

impl ExecutionHost for Host {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    if let Some(nested) = NESTED.with(|slot| slot.borrow_mut().take()) {
      nested();
    }
    if let Some(hold) = HOLD.with(|slot| slot.borrow_mut().take()) {
      hold.entered.send(()).unwrap();
      receive(&hold.release, "release of the held spawn");
      assert!(!hold.panics, "{INJECTED_PANIC}");
    }
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    (MODE.get() == HostMode::Waitable).then(|| Box::new(Latch::new()) as Box<dyn WakeSignal>)
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    (MODE.get() == HostMode::Waitable).then(|| Box::new(Latch::new()) as Box<dyn CompletionSignal>)
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

define_execution_host!(Host);

#[derive(Default)]
struct Boundary {
  queue: Mutex<(bool, VecDeque<Envelope>)>,
}

impl ShardBoundary for Boundary {
  fn post(&self, envelope: Envelope) {
    let mut queue = self.queue.lock().unwrap();
    if !queue.0 {
      queue.1.push_back(envelope);
    }
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().1.pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().1.is_empty()
  }

  fn close(&self) {
    self.queue.lock().unwrap().0 = true;
  }

  fn is_closed(&self) -> bool {
    self.queue.lock().unwrap().0
  }

  fn monotonic_time(&self) -> Option<Duration> {
    static STARTED: LazyLock<Instant> = LazyLock::new(Instant::now);
    Some(STARTED.elapsed())
  }
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

fn receive<T>(receiver: &Receiver<T>, operation: &str) -> T {
  receiver.recv_timeout(dilated(STEP_LIMIT)).unwrap_or_else(|error| panic!("{operation}: {error:?}"))
}

fn panic_text(payload: PanicPayload) -> String {
  if let Some(message) = payload.downcast_ref::<String>() {
    return message.clone();
  }
  payload.downcast_ref::<&str>().copied().unwrap_or("non-string panic").to_owned()
}

fn spawn<T: Send + 'static>(mode: HostMode, body: impl FnOnce() -> T + Send + 'static) -> Receiver<Result<T, String>> {
  let (complete, result) = mpsc::channel();
  thread::spawn(move || {
    MODE.set(mode);
    drop(complete.send(panic::catch_unwind(AssertUnwindSafe(body)).map_err(panic_text)));
  });
  result
}

fn on_host<T: Send + 'static>(mode: HostMode, body: impl FnOnce() -> T + Send + 'static) -> T {
  receive(&spawn(mode, body), "test body").unwrap_or_else(|message| panic!("on {mode:?}: {message}"))
}

fn receptionist_path(system: &ClassicSystem) -> ActorPath {
  system.system_guardian().path().with_child("localReceptionist")
}

type Access = Result<ActorRef<ReceptionistCommand>, String>;

fn access(body: impl FnOnce() -> ActorRef<ReceptionistCommand>) -> Access {
  panic::catch_unwind(AssertUnwindSafe(body)).map_err(panic_text)
}

#[test]
fn typed_system_prepares_its_receptionist_before_the_guardian_on_every_host() {
  for mode in HOSTS {
    on_host(mode, move || {
      let (seen, guardian_saw) = mpsc::channel();
      let guardian = Behaviors::setup(move |context| {
        seen.send(context.system().receptionist()).unwrap();
        Behaviors::empty::<()>()
      });
      let mut system = ActorSystem::new(guardian, "receptionist-v4-prepared", Arc::new(Boundary::default()));
      let path = receptionist_path(system.classic_system());
      assert!(!system.classic_system().resolve_actor_ref(&path).is_terminated(), "prepared before startup returned");
      system.classic_system_mut().run_until_idle();
      let first = receive(&guardian_saw, "the guardian's setup read the receptionist");
      assert_eq!(first.path(), &path);

      let system = Arc::new(system);
      let gate = Arc::new(Barrier::new(3));
      let outside = [Arc::clone(&system), Arc::clone(&system)].map(|system| {
        let gate = Arc::clone(&gate);
        spawn(mode, move || {
          gate.wait();
          (Receptionist::get(&*system), system.receptionist())
        })
      });
      gate.wait();
      let [(got_a, ref_a), (got_b, ref_b)] = outside.map(|done| receive(&done, "outside access").unwrap());
      assert!(Arc::ptr_eq(&got_a, &got_b), "one receptionist extension");
      for reference in [got_a.actor_ref(), &ref_a, &ref_b] {
        assert_eq!(reference, &first);
      }
    });
  }
}

#[test]
fn typed_preparation_failure_fails_the_constructor_on_every_host() {
  for mode in HOSTS {
    on_host(mode, || {
      let section =
        DeploymentSection { dispatcher: "missing-receptionist-dispatcher".into(), ..DeploymentSection::default() };
      let deployer = Deployer::from_sections([("/localReceptionist".into(), section)]).unwrap();
      let setup = ActorSystemSetup::empty().with_setup(deployer);
      let started = panic::catch_unwind(AssertUnwindSafe(|| {
        ActorSystem::with_setup(
          Behaviors::empty::<()>(),
          "receptionist-v4-broken",
          Arc::new(Boundary::default()),
          setup,
        )
      }));
      let Err(payload) = started else { panic!("startup succeeded with a broken receptionist deployment") };
      let message = panic_text(payload);
      assert!(message.contains("extension preparation failed: ActorCreationError"), "{message}");
      assert!(message.contains("missing-receptionist-dispatcher"), "{message}");
    });
  }
}

#[test]
fn classic_system_keeps_its_receptionist_lazy_on_every_host() {
  for mode in HOSTS {
    on_host(mode, || {
      let classic = ClassicSystem::new("receptionist-v4-classic", Arc::new(Boundary::default()));
      let path = receptionist_path(&classic);
      assert!(classic.resolve_actor_ref(&path).is_terminated(), "a classic system does not start the receptionist");
      let first = classic.to_typed().unwrap().receptionist();
      assert_eq!(first.path(), &path);
      assert_eq!(Receptionist::get(&classic).actor_ref(), &first);
    });
  }
}

/// Starts the receptionist of an unprepared classic system on `mode`'s host
/// with `leader`, holds its spawn, and lets `follower` reach it meanwhile.
struct Contest {
  classic: Arc<ClassicSystem>,
  leader: Receiver<Result<Access, String>>,
  follower: Receiver<Result<Access, String>>,
  release: Sender<()>,
  follower_waits: Option<Receiver<()>>,
}

impl Contest {
  fn start(mode: HostMode, name: &str, panics: bool, deadline: Option<Duration>) -> Self {
    let setup = deadline.map_or_else(ActorSystemSetup::empty, |deadline| {
      ActorSystemSetup::empty().with_setup(ExtensionCreationTimeout::new(deadline))
    });
    let classic = Arc::new(ClassicSystem::with_setup(name, Arc::new(Boundary::default()), setup));
    let (hold, entered, release) = hold(panics);
    let owner = Arc::clone(&classic);
    let leader = spawn(mode, move || {
      HOLD.with(|slot| *slot.borrow_mut() = Some(hold));
      access(|| owner.to_typed().unwrap().receptionist())
    });
    receive(&entered, "the leader is spawning the receptionist");
    let (waiting, follower_waits) = mpsc::channel();
    let joiner = Arc::clone(&classic);
    let follower = spawn(mode, move || {
      WAITING.with(|slot| *slot.borrow_mut() = Some(waiting));
      access(|| Receptionist::get(&*joiner).actor_ref().clone())
    });
    let follower_waits = (mode == HostMode::Waitable).then_some(follower_waits);
    Self { classic, leader, follower, release, follower_waits }
  }

  fn finish(self) -> (Access, Access, Access) {
    self.release.send(()).unwrap();
    let leader = receive(&self.leader, "the leader returned").unwrap();
    let follower = receive(&self.follower, "the follower returned").unwrap();
    let later = access(|| self.classic.to_typed().unwrap().receptionist());
    (leader, follower, later)
  }
}

#[test]
fn waitable_followers_share_the_unprepared_receptionist_past_the_classic_deadline() {
  on_host(HostMode::Waitable, || {
    let deadline = dilated(Duration::from_millis(40));
    let contest = Contest::start(HostMode::Waitable, "receptionist-v4-wait", false, Some(deadline));
    receive(contest.follower_waits.as_ref().unwrap(), "the follower waits for the publication");
    let early = contest.follower.recv_timeout(deadline * 3);
    assert!(matches!(early, Err(RecvTimeoutError::Timeout)), "the typed follower kept the classic deadline");
    let path = receptionist_path(&contest.classic);
    let (leader, follower, later) = contest.finish();
    assert_eq!(leader, follower);
    assert_eq!(leader, later);
    assert_eq!(leader.unwrap().path(), &path);
  });
}

/// A taken name is refused before the spawn does anything else
/// (`dungeon/Children.scala:260-318`), and the registry keeps that failure.
#[test]
fn every_access_gets_the_failure_of_a_receptionist_whose_name_is_taken() {
  for mode in HOSTS {
    on_host(mode, move || {
      let classic = Arc::new(ClassicSystem::new("receptionist-v4-taken", Arc::new(Boundary::default())));
      classic.to_typed().unwrap().system_actor_of(Behaviors::empty::<()>(), "localReceptionist").unwrap();
      let first = access(|| classic.to_typed().unwrap().receptionist()).unwrap_err();
      assert!(first.contains("ActorCreationError") && first.contains("[localReceptionist] is not unique"), "{first}");
      let other = Arc::clone(&classic);
      let elsewhere = spawn(mode, move || access(|| Receptionist::get(&*other).actor_ref().clone()));
      assert_eq!(receive(&elsewhere, "the access of another thread").unwrap().unwrap_err(), first);
    });
  }
}

#[test]
fn panicking_leader_keeps_its_panic_and_releases_the_waiting_follower() {
  on_host(HostMode::Waitable, || {
    let contest = Contest::start(HostMode::Waitable, "receptionist-v4-panic", true, None);
    receive(contest.follower_waits.as_ref().unwrap(), "the follower waits for the publication");
    let (leader, follower, later) = contest.finish();
    let leader = leader.unwrap_err();
    assert!(leader.contains(INJECTED_PANIC), "the leader sees its own panic, not an error: {leader}");
    let follower = follower.unwrap_err();
    assert!(!follower.contains(INJECTED_PANIC), "{follower}");
    assert!(follower.contains("ExtensionCreationPanicked") || follower.contains("panicked"), "{follower}");
    assert_eq!(later.unwrap_err(), follower, "the failure the panic left is retained");
  });
}

#[test]
fn known_reentry_returns_without_waiting_on_itself() {
  on_host(HostMode::Waitable, || {
    let classic = Arc::new(ClassicSystem::new("receptionist-v4-reentry", Arc::new(Boundary::default())));
    let (nested_result, nested_seen) = mpsc::channel();
    let nested = Arc::clone(&classic);
    NESTED.with(|slot| {
      *slot.borrow_mut() = Some(Box::new(move || {
        nested_result.send(access(|| nested.to_typed().unwrap().receptionist())).unwrap();
      }));
    });
    let outer = access(|| classic.to_typed().unwrap().receptionist());
    let nested = receive(&nested_seen, "the nested access returned");
    assert!(nested.unwrap_err().contains("ExtensionInProgress"));
    assert_eq!(outer.unwrap().path(), &receptionist_path(&classic));
  });
}

/// The case #2598 leaves open: an unprepared classic system, adapted after
/// its start on a host that cannot wait, fails the follower of a concurrent
/// first access instead of sharing the leader's receptionist.
#[test]
fn no_signal_follower_of_an_unprepared_classic_system_gets_the_in_progress_failure() {
  on_host(HostMode::NoSignal, || {
    let contest = Contest::start(HostMode::NoSignal, "receptionist-v4-nosignal", false, None);
    let follower = receive(&contest.follower, "the follower returned while the leader is held").unwrap();
    contest.release.send(()).unwrap();
    let leader = receive(&contest.leader, "the leader returned").unwrap();
    let later = access(|| contest.classic.to_typed().unwrap().receptionist());
    let path = receptionist_path(&contest.classic);
    assert!(follower.unwrap_err().contains("ExtensionInProgress"));
    assert_eq!(leader.unwrap().path(), &path);
    assert_eq!(later.unwrap().path(), &path);
  });
}

#[test]
fn sequential_first_access_of_an_unprepared_classic_system_works_without_a_wait_signal() {
  on_host(HostMode::NoSignal, || {
    let classic = ClassicSystem::new("receptionist-v4-sequential", Arc::new(Boundary::default()));
    let first = classic.to_typed().unwrap().receptionist();
    assert_eq!(first.path(), &receptionist_path(&classic));
    assert_eq!(Receptionist::get(&classic).actor_ref(), &first);
  });
}

#[test]
fn classic_system_that_selects_the_preparation_shares_the_receptionist_without_a_wait_signal() {
  on_host(HostMode::NoSignal, || {
    let setup = ActorSystemSetup::empty().with_setup(Receptionist::preparation());
    let classic = Arc::new(ClassicSystem::with_setup("receptionist-v4-opt-in", Arc::new(Boundary::default()), setup));
    let path = receptionist_path(&classic);
    assert!(!classic.resolve_actor_ref(&path).is_terminated(), "prepared while the classic system started");
    let adapter = classic.cached_adapter(|_| -> ActorSystem<Infallible> { panic!("the start creates the adapter") });
    assert!(adapter.is_ok(), "the adapter is there before the first conversion");
    let gate = Arc::new(Barrier::new(2));
    let callers = [Arc::clone(&classic), Arc::clone(&classic)].map(|classic| {
      let gate = Arc::clone(&gate);
      spawn(HostMode::NoSignal, move || {
        gate.wait();
        (classic.to_typed().unwrap().receptionist(), Receptionist::get(&*classic).actor_ref().clone())
      })
    });
    for caller in callers {
      let (adapted, got) = receive(&caller, "concurrent first access").unwrap();
      assert_eq!(adapted.path(), &path);
      assert_eq!(got, adapted);
    }
  });
}

/// The adapter that a context without a wait signal finds in the making, and
/// what a panic of that context leaves.
#[test]
fn conversions_report_an_adapter_in_the_making_and_a_failed_one() {
  on_host(HostMode::NoSignal, || {
    let mut classic = Arc::new(ClassicSystem::new("conversion-nosignal", Arc::new(Boundary::default())));
    let (hold, entered, release) = hold(true);
    let owner = Arc::clone(&classic);
    let leader = spawn(HostMode::NoSignal, move || {
      let created = owner.cached_adapter(|_| -> ActorSystem<Infallible> {
        hold.entered.send(()).unwrap();
        receive(&hold.release, "release of the held conversion");
        panic!("{INJECTED_PANIC}")
      });
      created.is_ok()
    });
    receive(&entered, "the leader is creating the adapter");
    assert_eq!(classic.to_typed().err().unwrap().cause_name(), "ExtensionInProgress");

    release.send(()).unwrap();
    assert_eq!(receive(&leader, "the leader ended"), Err(INJECTED_PANIC.to_owned()));
    assert_eq!(classic.to_typed().err().unwrap().cause_name(), "ExtensionCreationPanicked");
    let classic = Arc::get_mut(&mut classic).expect("the leader has let go of the system");
    let (seen, sees) = mpsc::channel();
    let asks_for_its_system = || {
      let seen = seen.clone();
      Behaviors::setup(move |context: &mut dyn ActorContext<()>| {
        let asked = panic::catch_unwind(AssertUnwindSafe(|| context.system().name().to_owned()));
        seen.send(asked.map_err(panic_text)).unwrap();
        Behaviors::empty()
      })
    };
    classic.spawn(asks_for_its_system(), "named", &Props::empty()).expect("the start does not ask for the adapter");
    classic.spawn_anonymous(asks_for_its_system(), &Props::empty());
    classic.run_until_idle();
    let kept = classic.to_typed().err().unwrap().to_string();
    for actor in ["the named actor", "the anonymous actor"] {
      assert_eq!(receive(&sees, actor), Err(kept.clone()), "{actor} gets the kept failure of the creation");
    }
  });
}

struct CallerExtension;

impl Extension for CallerExtension {}

struct CallerExtensionId;

impl ExtensionId for CallerExtensionId {
  type Ext = CallerExtension;

  fn create_extension(&self, _: &mut ClassicSystem) -> Result<CallerExtension, ExtensionError> {
    Ok(CallerExtension)
  }
}

fn prepare_caller_extension(system: &ClassicSystem) -> Result<(), ExtensionError> {
  system.downgrade().register_typed_extension_with(&CallerExtensionId, |_| Ok(CallerExtension)).map(drop)
}

/// The typed constructor adds the receptionist's preparation to the caller's
/// instead of replacing it: the caller's preparation of another extension
/// still runs, and the caller's own receptionist preparation does not start
/// a second receptionist.
#[test]
fn typed_constructor_keeps_the_callers_preparations_on_every_host() {
  for mode in HOSTS {
    on_host(mode, || {
      let callers =
        ExtensionPreparation::new::<CallerExtensionId>(prepare_caller_extension).then(Receptionist::preparation());
      let setup = ActorSystemSetup::empty().with_setup(callers);
      let system = ActorSystem::with_setup(
        Behaviors::empty::<()>(),
        "receptionist-v4-joined",
        Arc::new(Boundary::default()),
        setup,
      );
      let classic = system.classic_system();
      assert!(classic.has_extension(&CallerExtensionId), "the caller's preparation still ran");
      let path = receptionist_path(classic);
      assert!(!classic.resolve_actor_ref(&path).is_terminated(), "the receptionist was prepared");
      assert_eq!(system.receptionist().path(), &path);
      assert_eq!(Receptionist::get(&system).actor_ref().path(), &path);
    });
  }
}
