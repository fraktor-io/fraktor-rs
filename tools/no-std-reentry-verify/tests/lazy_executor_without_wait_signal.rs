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

//! #1513: a task submitted while another caller makes the boundary's
//! dispatcher executor, on a host that names no execution context and has
//! no wait signal. Such a host cannot block the caller, so it makes an
//! executor of its own; the first installed serves both tasks and the other
//! is shut down unused.

#![cfg(not(feature = "std"))]

use std::{
  env,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
  },
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
// Links the host this crate defines.
use no_std_reentry_verify as _;

const LIMIT: Duration = Duration::from_secs(10);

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

/// Runs each task on the caller's thread, as the `n`th executor made.
struct InlineExecutor {
  n: usize,
  ran: mpsc::Sender<(usize, &'static str)>,
  shutdowns: Arc<AtomicUsize>,
}

impl DispatcherExecutor for InlineExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.ran.send((self.n, "runs a task")).unwrap();
    task.run();
    Ok(())
  }

  fn shutdown(&self) {
    self.ran.send((self.n, "shut down")).unwrap();
    self.shutdowns.fetch_add(1, Ordering::SeqCst);
  }
}

/// Makes its first executor only after the test lets it.
struct GatedFactory {
  calls: AtomicUsize,
  shutdowns: Arc<AtomicUsize>,
  events: Mutex<mpsc::Sender<(usize, &'static str)>>,
  entered: Mutex<mpsc::Sender<()>>,
  release: Mutex<mpsc::Receiver<()>>,
}

impl DispatcherExecutorFactory for GatedFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    let n = self.calls.fetch_add(1, Ordering::SeqCst);
    if n == 0 {
      self.entered.lock().unwrap().send(()).unwrap();
      self.release.lock().unwrap().recv_timeout(dilated(LIMIT)).unwrap();
    }
    let ran = self.events.lock().unwrap().clone();
    Box::new(InlineExecutor { n, ran, shutdowns: Arc::clone(&self.shutdowns) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

struct FactoryBoundary {
  factory: Arc<GatedFactory>,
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

struct FixedClock;

impl Clock for FixedClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

#[test]
fn a_task_submitted_while_the_executor_is_made_runs_on_the_executor_installed_first() {
  let (entered_tx, entered) = mpsc::channel();
  let (release, release_rx) = mpsc::channel();
  let (events_tx, events) = mpsc::channel();
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let factory = Arc::new(GatedFactory {
    calls: AtomicUsize::new(0),
    shutdowns: Arc::clone(&shutdowns),
    events: Mutex::new(events_tx.clone()),
    entered: Mutex::new(entered_tx),
    release: Mutex::new(release_rx),
  });
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(FixedClock)));
  let system = ActorSystem::with_setup(
    "LazyWithoutWaitSignal",
    Arc::new(FactoryBoundary { factory: Arc::clone(&factory) }),
    setup,
  );
  let context = system.execution_context();

  let first_context = Arc::clone(&context);
  let first_ran = events_tx.clone();
  let first = thread::spawn(move || {
    first_context
      .execute(Box::new(move || first_ran.send((usize::MAX, "first")).unwrap()))
      .expect("the executor takes the first task");
  });
  entered.recv_timeout(dilated(LIMIT)).expect("the first task makes the executor");

  let second = catch_unwind(AssertUnwindSafe(|| {
    context
      .execute(Box::new(move || events_tx.send((usize::MAX, "second")).unwrap()))
      .expect("the executor takes the second task");
  }));
  release.send(()).unwrap();
  let deadline = Instant::now() + dilated(LIMIT);
  while !first.is_finished() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(1)));
  }
  assert!(first.is_finished(), "the first submission returns");
  first.join().expect("the first submission returns");

  let message = second.err().map(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|text| text.to_string()))
      .unwrap_or_default()
  });
  assert_eq!(message, None, "the second submission panicked");
  assert_eq!(
    events.try_iter().collect::<Vec<_>>(),
    [(1, "runs a task"), (usize::MAX, "second"), (0, "shut down"), (1, "runs a task"), (usize::MAX, "first")],
    "the second caller installs its executor, which runs both tasks; the first caller's is shut down unused"
  );
  assert_eq!(factory.calls.load(Ordering::SeqCst), 2, "each caller made one executor");
  assert_eq!(shutdowns.load(Ordering::SeqCst), 1);
}
