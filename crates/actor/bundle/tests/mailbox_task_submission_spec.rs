// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ports `MailboxTaskSubmissionSpec` (Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/dispatch/MailboxTaskSubmissionSpec.scala`).
//!
//! A `ForkJoinTask` keeps its completion and its cancellation, so a mailbox that
//! was one could not be handed to its pool again and again. In fraktor a pool
//! takes a [`Runnable`], which stands for one run and has neither state.
//!
//! "not run a cancelled ForkJoinTask submitted as a Runnable" (`:80-91`) and
//! "complete a ForkJoinTask submitted as a Runnable" (`:93-104`) are excluded:
//! there is no task with such a state to submit
//! (`docs/pekko-differences/3571-fork-join-task-state.yaml`).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutor, ForkJoinExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, RunnableVTable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const RECORDED: &str = "recorded-dispatcher";

/// `awaitAssert`: waits for `condition` at most the three seconds of `remainingOrDefault`.
fn await_cond(what: &str, mut condition: impl FnMut() -> bool) {
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  while !condition() {
    assert!(Instant::now() < deadline, "{what}");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
}

/// The mailbox that each task of the recorded dispatcher is a run of.
type Submissions = Arc<Mutex<Vec<Option<usize>>>>;

struct Recorded {
  pool: Box<dyn DispatcherExecutor>,
  submissions: Submissions,
}

impl DispatcherExecutor for Recorded {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.submissions.lock().unwrap().push(task.affinity_key());
    self.pool.execute(task)
  }

  fn shutdown(&self) {
    self.pool.shutdown();
  }
}

struct RecordedFactory {
  pools: ForkJoinExecutorFactory,
  submissions: Submissions,
}

impl DispatcherExecutorFactory for RecordedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Recorded { pool: self.pools.create(name), submissions: Arc::clone(&self.submissions) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct Counting(Arc<AtomicUsize>);

impl Actor for Counting {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Has two implementations for a type that can be cloned, so that naming the
/// constant for such a type does not compile.
trait UsedUpByOneRun<Marker> {
  const HOLDS: bool = true;
}

impl<T> UsedUpByOneRun<()> for T {}
impl<T: Clone> UsedUpByOneRun<u8> for T {}

// "Mailbox" must: not be a ForkJoinTask
//
// `classOf[Mailbox]` has no counterpart outside the kernel. What the pool gets
// says the same: one task for each run of the mailbox, which that run uses up.
#[test]
fn not_be_a_fork_join_task() {
  const { assert!(<Runnable as UsedUpByOneRun<_>>::HOLDS) };

  let submissions = Submissions::default();
  let pools = ForkJoinExecutorFactory::new(NonZeroUsize::new(2).expect("two threads"));
  let factory = RecordedFactory { pools, submissions: Arc::clone(&submissions) };
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_executor(RECORDED, Arc::new(factory), Throughput::new(5)));
  let mut system = ActorSystem::with_setup("MailboxTaskSubmissionSpec", Arc::new(ChannelBoundary::new()), setup);
  let handled = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&handled);
  let actor = system.actor_of(Props::new(move || Counting(Arc::clone(&counter))).with_dispatcher(RECORDED));

  let mut sent = 0;
  while submissions.lock().unwrap().len() < 5 {
    actor.tell("run once more", system.dead_letters());
    sent += 1;
    await_cond("the mailbox runs again after each of its runs", || handled.load(Ordering::SeqCst) == sent);
  }

  let submissions = submissions.lock().unwrap();
  assert!(submissions[0].is_some(), "a run of a mailbox names its mailbox");
  assert!(submissions.iter().all(|mailbox| *mailbox == submissions[0]), "one mailbox, a task for each run");
}

/// One `Runnable` of Pekko: what stays when it is submitted again.
#[derive(Default)]
struct Reused {
  runs: AtomicUsize,
  dropped_unrun: AtomicUsize,
  fails_first: AtomicBool,
}

static REUSED: RunnableVTable = RunnableVTable { run: Reused::run, drop: Reused::drop_unrun };

impl Reused {
  /// Returns one more run of `this`, at the address of every other one, as the
  /// runs of one mailbox are.
  fn submission(this: &Arc<Self>) -> Runnable {
    let data = Arc::into_raw(Arc::clone(this)).cast::<()>();
    // SAFETY: `data` is a reference count of its own, which either function
    // takes back once. `Reused` is `Sync`, so any thread may do so.
    unsafe { Runnable::from_raw(data, &REUSED) }
  }

  /// # Safety
  ///
  /// `data` comes from `submission`, and nobody has taken it back.
  unsafe fn run(data: *const ()) {
    // SAFETY: as the caller promises.
    let this = unsafe { Arc::from_raw(data.cast::<Self>()) };
    this.runs.fetch_add(1, Ordering::SeqCst);
    assert!(!this.fails_first.swap(false, Ordering::SeqCst), "expected test failure");
  }

  /// # Safety
  ///
  /// As for [`run`](Self::run).
  unsafe fn drop_unrun(data: *const ()) {
    // SAFETY: as the caller promises.
    let this = unsafe { Arc::from_raw(data.cast::<Self>()) };
    this.dropped_unrun.fetch_add(1, Ordering::SeqCst);
  }

  fn counts(&self) -> (usize, usize) {
    (self.runs.load(Ordering::SeqCst), self.dropped_unrun.load(Ordering::SeqCst))
  }
}

/// A pool of one thread. It is at full throttle until that thread rests, which
/// stands for `isQuiescent`, and a run that fails takes its only thread away.
fn new_pool() -> ForkJoinExecutor {
  ForkJoinExecutor::new("MailboxTaskSubmissionSpec-worker", NonZeroUsize::MIN)
}

// "PekkoForkJoinPool" must: run a plain reused Runnable again after one of its runs threw
#[test]
fn run_a_plain_reused_runnable_again_after_one_of_its_runs_threw() {
  let pool = new_pool();
  let task = Arc::new(Reused { fails_first: AtomicBool::new(true), ..Reused::default() });

  pool.execute(Reused::submission(&task)).expect("the pool takes the first run");
  await_cond("the first run", || task.counts() == (1, 0));
  // Let the first run finish failing before checking a subsequent submission.
  await_cond("the pool rests", || !pool.is_at_full_throttle());
  pool.execute(Reused::submission(&task)).expect("the pool takes the second run");
  await_cond("the second run", || task.counts() == (2, 0));
  pool.shutdown();
}

// Auxiliary to the two excluded cases: `ForkJoinExecutor` takes a task as it is
// and makes the one call that it stands for. It runs the task it has when it
// shuts down, and gives one that comes later back.
#[test]
fn a_task_runs_once_and_is_never_dropped_by_the_pool() {
  let pool = new_pool();
  let task = Arc::new(Reused::default());

  pool.execute(Reused::submission(&task)).expect("the pool takes the task");
  pool.shutdown();
  await_cond("the run", || Arc::strong_count(&task) == 1);
  assert_eq!(task.counts(), (1, 0), "(runs, dropped without a run)");

  let refused = pool.execute(Reused::submission(&task)).expect_err("the pool has shut down");
  assert_eq!(task.counts(), (1, 0), "the refusal holds the task");
  drop(refused);
  assert_eq!(task.counts(), (1, 1), "whoever drops the refusal drops the task");
}
