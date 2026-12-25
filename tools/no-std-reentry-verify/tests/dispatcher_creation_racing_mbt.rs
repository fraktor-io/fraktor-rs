// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! #1513: replays the runs of `crates/actor/kernel/specs/impl/dispatcher_creation_impl.qnt`
//! on a host that cannot block a caller (`initRacingHost`), through a
//! system's execution context on a boundary whose factory makes the
//! executor. Without `std` this crate's host names no execution context and
//! has no wait signal. The spec's callers `first` and `second` are threads
//! that submit a task; the factory holds each until the trace makes it
//! return or panic. Where each caller is and how many executors were shut
//! down are compared with the trace after every step. The kernel's own
//! replay (`dispatcher_creation_mbt_test.rs`) covers the host that can wait.
//!
//! With `std` the host is the standard library's, which blocks a caller, so
//! each run parts from the trace where `second` waits instead of racing:
//! the same replay shows that the host decides.

use std::{
  cell::Cell,
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex, Weak,
  },
  thread::{self, JoinHandle},
  thread_local,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, ClockSetup},
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::Clock;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
// Links the host this crate defines.
use no_std_reentry_verify as _;
use serde::Deserialize;

/// The step a run first parts from the trace at on a host that can block a
/// caller, or when the dispatcher refuses a caller that cannot wait.
const WAITING_HOST_PARTS_AT: &str = "secondJoins";

const LIMIT: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_secs(1);
const FACTORY_FAILED: &str = "the factory failed";
const REJECTED_TWICE: &str = "executeTask was rejected twice!";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  shutdowns: i64,
  first: String,
  second: String,
  reentry: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  racing_callers_share_one_executor_test: Vec<State>,
  racer_installs_first_test: Vec<State>,
  racer_survives_reserver_panic_test: Vec<State>,
  reentry_races_without_context_test: Vec<State>,
  reentry_installs_before_join_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RefuseWithoutWaiting {
  refuse_without_waiting_strands_test: Vec<State>,
}

/// What the replay sees after a step.
#[derive(PartialEq, Debug)]
struct Seen {
  shutdowns: i64,
  first: &'static str,
  second: &'static str,
  reentry: &'static str,
}

const IN_FACTORY: &str = "in factory";
const RUNNING: &str = "running";

fn caller_seen(caller: &str) -> &'static str {
  match caller {
    | "idle" => "idle",
    | "creating" | "racing" | "stale" => IN_FACTORY,
    | "waiting" => "waiting",
    | "got" => "got",
    | "refused" => "refused",
    | "panicked" => "panicked",
    | other => panic!("the trace has no caller state {other}"),
  }
}

impl State {
  fn expected(&self) -> Seen {
    Seen {
      shutdowns: self.shutdowns,
      first: caller_seen(&self.first),
      second: caller_seen(&self.second),
      reentry: caller_seen(&self.reentry),
    }
  }
}

thread_local! {
  /// The caller of the trace the current thread plays.
  static CALLER: Cell<Option<usize>> = const { Cell::new(None) };
  /// The factory calls back into the dispatcher on this thread.
  static NESTED: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Release {
  Make,
  Panic,
  /// The factory calls back into the dispatcher, and goes on waiting.
  Reenter,
}

/// The executor the factory's call back makes, which no caller of the trace
/// holds.
const MADE_BY_REENTRY: usize = 2;

/// Runs each task on the caller's thread, and records which executor ran a
/// task or was shut down by the caller whose factory call made it.
struct InlineExecutor {
  maker: usize,
  shutdowns: Arc<AtomicUsize>,
  ran: Arc<Mutex<Vec<usize>>>,
  shut: Arc<Mutex<Vec<usize>>>,
}

impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.ran.lock().unwrap().push(self.maker);
    task.run();
    Ok(())
  }

  fn shutdown(&self) {
    self.shut.lock().unwrap().push(self.maker);
    self.shutdowns.fetch_add(1, Ordering::SeqCst);
  }
}

/// Holds the call of each caller until the trace releases it.
struct HeldFactory {
  shutdowns: Arc<AtomicUsize>,
  /// The makers of the executors that ran a task, in order.
  ran: Arc<Mutex<Vec<usize>>>,
  /// The makers of the executors shut down, in order.
  shut: Arc<Mutex<Vec<usize>>>,
  releases: [Mutex<mpsc::Receiver<Release>>; 2],
  in_factory: [AtomicBool; 2],
  /// The execution context the factory calls back into.
  context: Mutex<Option<Weak<dyn TaskExecutor>>>,
  /// What the factory's call back got.
  reentry: Mutex<&'static str>,
}

impl HeldFactory {
  /// Submits a task from inside the factory, as a factory that calls back
  /// into its dispatcher does.
  fn reenter(&self) {
    let context = self.context.lock().unwrap().as_ref().and_then(Weak::upgrade).expect("the system's context");
    NESTED.with(|nested| nested.set(true));
    let outcome = submit_on(&*context);
    NESTED.with(|nested| nested.set(false));
    *self.reentry.lock().unwrap() = outcome;
  }
}

impl DispatcherExecutorFactory for HeldFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    let held = CALLER.with(Cell::get).filter(|_| !NESTED.with(Cell::get));
    let maker = held.unwrap_or(MADE_BY_REENTRY);
    if let Some(caller) = held {
      self.in_factory[caller].store(true, Ordering::SeqCst);
      let release = loop {
        let release = self.releases[caller].lock().unwrap().recv_timeout(dilated(LIMIT)).unwrap_or(Release::Make);
        if release != Release::Reenter {
          break release;
        }
        self.reenter();
      };
      self.in_factory[caller].store(false, Ordering::SeqCst);
      assert!(release == Release::Make, "{FACTORY_FAILED}");
    }
    Box::new(InlineExecutor {
      maker,
      shutdowns: Arc::clone(&self.shutdowns),
      ran: Arc::clone(&self.ran),
      shut: Arc::clone(&self.shut),
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct FactoryBoundary {
  factory: Arc<HeldFactory>,
}

impl ShardBoundary for FactoryBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    Some(Arc::clone(&self.factory) as Arc<dyn DispatcherExecutorFactory>)
  }
}

/// Submits a task to `context`: the caller got the executor when the task
/// ran, and was refused when the submission was rejected.
fn submit_on(context: &dyn TaskExecutor) -> &'static str {
  let ran = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ran);
  let submitted = catch_unwind(AssertUnwindSafe(|| {
    context.execute(Box::new(move || flag.store(true, Ordering::SeqCst)));
  }));
  match submitted {
    | Ok(()) if ran.load(Ordering::SeqCst) => "got",
    | Ok(()) => "lost",
    | Err(payload) => {
      let text = payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
        .unwrap_or_default();
      if text.contains(REJECTED_TWICE) {
        "refused"
      } else if text.contains(FACTORY_FAILED) {
        "panicked"
      } else {
        "other panic"
      }
    },
  }
}

/// A system and the two callers of a run.
struct Rig {
  _system: ActorSystem,
  context: Arc<dyn TaskExecutor>,
  factory: Arc<HeldFactory>,
  releases: [mpsc::Sender<Release>; 2],
  threads: [Option<JoinHandle<&'static str>>; 2],
  outcomes: [&'static str; 2],
}

struct FixedClock;

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

impl Rig {
  fn new() -> Self {
    let (first, first_release) = mpsc::channel();
    let (second, second_release) = mpsc::channel();
    let factory = Arc::new(HeldFactory {
      shutdowns: Arc::new(AtomicUsize::new(0)),
      ran: Arc::new(Mutex::new(Vec::new())),
      shut: Arc::new(Mutex::new(Vec::new())),
      releases: [Mutex::new(first_release), Mutex::new(second_release)],
      in_factory: [AtomicBool::new(false), AtomicBool::new(false)],
      context: Mutex::new(None),
      reentry: Mutex::new("idle"),
    });
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(FixedClock)));
    let system =
      ActorSystem::with_setup("RacingHost", Arc::new(FactoryBoundary { factory: Arc::clone(&factory) }), setup);
    let context = system.execution_context();
    *factory.context.lock().unwrap() = Some(Arc::downgrade(&context));
    Self {
      _system: system,
      context,
      factory,
      releases: [first, second],
      threads: [None, None],
      outcomes: ["idle", "idle"],
    }
  }

  /// `caller` submits a task on a thread of its own: it got the executor
  /// when the task ran, and was refused when the submission was rejected.
  fn submit(&mut self, caller: usize) {
    let context = Arc::clone(&self.context);
    self.outcomes[caller] = RUNNING;
    self.threads[caller] = Some(thread::spawn(move || {
      CALLER.with(|slot| slot.set(Some(caller)));
      submit_on(&*context)
    }));
  }

  fn seen_caller(&mut self, caller: usize) -> &'static str {
    if self.threads[caller].as_ref().is_some_and(JoinHandle::is_finished) {
      let thread = self.threads[caller].take().expect("a finished thread");
      self.outcomes[caller] = thread.join().expect("the caller reports its outcome");
    }
    if self.threads[caller].is_none() {
      self.outcomes[caller]
    } else if self.factory.in_factory[caller].load(Ordering::SeqCst) {
      IN_FACTORY
    } else {
      RUNNING
    }
  }

  fn see(&mut self) -> Seen {
    Seen {
      shutdowns: i64::try_from(self.factory.shutdowns.load(Ordering::SeqCst)).expect("a small count"),
      first: self.seen_caller(0),
      second: self.seen_caller(1),
      reentry: *self.factory.reentry.lock().unwrap(),
    }
  }

  /// Lets every factory call return, and tells how each caller ended, or
  /// `None` for one that did not end within `SETTLE`: a caller the
  /// dispatcher never wakes is left behind.
  fn finish(self) -> Ended {
    let ran = Arc::clone(&self.factory.ran);
    let shut = Arc::clone(&self.factory.shut);
    let mut outcomes = self.outcomes.map(Some);
    for release in &self.releases {
      release.send(Release::Make).unwrap_or_default();
    }
    let deadline = Instant::now() + dilated(SETTLE);
    for (caller, thread) in self.threads.into_iter().enumerate() {
      let Some(thread) = thread else {
        continue;
      };
      while !thread.is_finished() && Instant::now() < deadline {
        thread::sleep(dilated(Duration::from_millis(1)));
      }
      outcomes[caller] = thread.is_finished().then(|| thread.join().expect("the caller reports its outcome"));
    }
    let ran = ran.lock().unwrap().clone();
    let shut = shut.lock().unwrap().clone();
    Ended { outcomes, ran, shut }
  }
}

/// How the callers of a run ended once every factory call returned, and the
/// makers of the executors that ran a task or were shut down.
#[derive(Debug)]
struct Ended {
  outcomes: [Option<&'static str>; 2],
  ran: Vec<usize>,
  shut: Vec<usize>,
}

/// The first step a run parts from its trace at.
#[derive(Debug)]
struct Divergence {
  action: String,
  expected: Seen,
  seen: Seen,
}

/// Does each action of `states` on a fresh system, and returns the first
/// step it does not match, or `None`, and how the callers ended.
fn replay(states: &[State]) -> (Option<Divergence>, Ended) {
  let mut rig = Rig::new();
  let mut found = None;
  for state in states {
    match state.action.as_str() {
      // Each caller's task is the inhabitant it holds.
      | "initRacingHost" | "initRefuseWithoutWaiting" | "arrive" => {},
      | "firstCreates" => rig.submit(0),
      | "secondCreates" | "secondJoins" => rig.submit(1),
      | "firstMakes" => rig.releases[0].send(Release::Make).expect("the first call listens"),
      | "secondMakes" => rig.releases[1].send(Release::Make).expect("the second call listens"),
      | "firstPanics" => rig.releases[0].send(Release::Panic).expect("the first call listens"),
      | "firstReenters" => rig.releases[0].send(Release::Reenter).expect("the first call listens"),
      | "secondPanics" => rig.releases[1].send(Release::Panic).expect("the second call listens"),
      | other => panic!("the replay has no action {other}"),
    }
    let expected = state.expected();
    let deadline = Instant::now() + dilated(SETTLE);
    let seen = loop {
      let seen = rig.see();
      if seen == expected || Instant::now() >= deadline {
        break seen;
      }
      thread::sleep(dilated(Duration::from_millis(1)));
    };
    if seen != expected {
      found = Some(Divergence { action: state.action.clone(), expected, seen });
      break;
    }
  }
  let ended = rig.finish();
  assert!(ended.outcomes.iter().all(Option::is_some), "a caller did not end: {ended:?}");
  (found, ended)
}

/// The first step `states` parts from its trace at, or `None`.
fn divergence(states: &[State]) -> Option<Divergence> {
  replay(states).0
}

#[test]
fn dispatcher_creation_racing_host_replays_on_the_execution_context() {
  let traces =
    itf::from_str::<Traces>(include_str!("../../../crates/actor/bundle/tests/dispatcher_creation_traces.json"))
      .expect("decode the dispatcher creation traces");
  // Each run with the maker of the executor installed first, which runs
  // every task while the other is shut down unused.
  let runs = [
    ("racingCallersShareOneExecutorTest", traces.racing_callers_share_one_executor_test, Some((0, 1))),
    ("racerInstallsFirstTest", traces.racer_installs_first_test, Some((1, 0))),
    ("racerSurvivesReserverPanicTest", traces.racer_survives_reserver_panic_test, None),
  ];
  for (name, states, installed) in runs {
    let (parted, ended) = replay(&states);
    if cfg!(feature = "std") {
      let parted = parted.unwrap_or_else(|| panic!("{name}: a host that waits parts from the racing run"));
      assert_waits_instead_of_racing(name, &parted);
      // Once the factory returns, the waiter takes the executor it made.
      assert_eq!(ended.outcomes, [Some("got"), Some("got")], "{name}: {ended:?}");
    } else if let Some(parted) = parted {
      panic!("{name}: {parted:?}");
    } else if let Some((kept, unused)) = installed {
      assert_eq!((ended.ran.as_slice(), ended.shut.as_slice()), (&[kept, kept][..], &[unused][..]), "{name}: {ended:?}");
    }
  }
  // The factory's call back races the factory on a host that names no
  // context; a host that does refuses it. A caller that asks after the call
  // back installed its executor takes it.
  let reentries = [
    ("reentryRacesWithoutContextTest", traces.reentry_races_without_context_test, &[MADE_BY_REENTRY; 2][..]),
    ("reentryInstallsBeforeJoinTest", traces.reentry_installs_before_join_test, &[MADE_BY_REENTRY; 3][..]),
  ];
  for (name, states, ran) in reentries {
    let (parted, ended) = replay(&states);
    if cfg!(feature = "std") {
      let parted = parted.unwrap_or_else(|| panic!("{name}: a host that names contexts parts from the racing call back"));
      assert_eq!(parted.action, "firstReenters", "{name}: {parted:?}");
      assert_eq!((parted.expected.reentry, parted.seen.reentry), ("got", "refused"), "{name}: {parted:?}");
    } else if let Some(parted) = parted {
      panic!("{name}: {parted:?}");
    } else {
      assert_eq!((ended.ran.as_slice(), ended.shut.as_slice()), (ran, &[0][..]), "{name}: {ended:?}");
    }
  }
}

// Negative control: the host refuses the caller that cannot wait, as the
// dispatcher did before it raced. A host that can wait parts from it at the
// same step.
#[test]
fn dispatcher_creation_racing_host_replay_rejects_refusal() {
  let refuse = itf::from_str::<RefuseWithoutWaiting>(include_str!(
    "../../../crates/actor/bundle/tests/dispatcher_creation_refuse_without_waiting_traces.json"
  ))
  .expect("decode the refuseWithoutWaiting traces");
  let parted = divergence(&refuse.refuse_without_waiting_strands_test).expect("the refusing run parts");
  if cfg!(feature = "std") {
    assert_waits_instead_of_racing("refuseWithoutWaitingStrandsTest", &parted);
  } else {
    assert_eq!(parted.action, WAITING_HOST_PARTS_AT, "{parted:?}");
    assert_eq!((parted.expected.second, parted.seen.second), ("refused", IN_FACTORY), "{parted:?}");
    assert_eq!(parted.seen.first, IN_FACTORY, "{parted:?}");
  }
}

/// A host that can wait parts from a run where the second caller races or is
/// refused: the second caller waits, neither in the factory nor done.
fn assert_waits_instead_of_racing(name: &str, parted: &Divergence) {
  assert_eq!(parted.action, WAITING_HOST_PARTS_AT, "{name}: {parted:?}");
  assert_eq!(parted.seen.second, RUNNING, "{name}: {parted:?}");
  assert_ne!(parted.expected.second, RUNNING, "{name}: {parted:?}");
  assert_eq!(parted.seen.first, IN_FACTORY, "{name}: {parted:?}");
}
