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

//! A scheduler whose tasks run only when a test fires them.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicBool, Ordering::SeqCst},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::actor::{
  scheduler::{Cancellable, RepeatControl, ScheduleError, Scheduler, SchedulerTask, TaskExecutor},
  setup::{ActorSystemSetup, SchedulerSetup},
};

struct HeldTask {
  delay: Duration,
  repeats: bool,
  task: Arc<dyn SchedulerTask>,
  handle: Arc<TaskHandle>,
}

#[derive(Default)]
struct TaskHandle {
  cancelled: AtomicBool,
  spent: AtomicBool,
}

impl TaskHandle {
  fn is_live(&self) -> bool {
    !self.cancelled.load(SeqCst) && !self.spent.load(SeqCst)
  }
}

impl Cancellable for TaskHandle {
  fn cancel(&self) -> bool {
    self.is_live() && !self.cancelled.swap(true, SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.cancelled.load(SeqCst)
  }
}

/// Keeps every scheduled task until the test fires it by delay.
#[derive(Clone, Default)]
pub(crate) struct HeldScheduler(Arc<Mutex<Vec<HeldTask>>>);

impl HeldScheduler {
  /// Returns a setup that installs this scheduler on an `ActorSystem`.
  pub(crate) fn setup(&self) -> ActorSystemSetup {
    let scheduler = self.clone();
    ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(move |_, _, _| Arc::new(scheduler.clone()) as Arc<dyn Scheduler>))
  }

  /// Returns how many live tasks wait for `delay`.
  pub(crate) fn live(&self, delay: Duration) -> usize {
    self.0.lock().expect("lock").iter().filter(|held| held.delay == delay && held.handle.is_live()).count()
  }

  /// Runs the single live task waiting for `delay`.
  pub(crate) fn run(&self, delay: Duration) {
    assert_eq!(self.live(delay), 1, "one task waits for {delay:?}");
    let (task, repeats, handle) = {
      let held = self.0.lock().expect("lock");
      let held = held.iter().find(|held| held.delay == delay && held.handle.is_live()).expect("a live task");
      (held.task.clone(), held.repeats, held.handle.clone())
    };
    if repeats {
      let stops = matches!(task.run_repeating(), RepeatControl::Stop);
      handle.spent.store(stops, SeqCst);
    } else {
      handle.spent.store(true, SeqCst);
      task.run();
    }
  }

  fn hold(
    &self,
    delay: Duration,
    repeats: bool,
    task: Arc<dyn SchedulerTask>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let handle = Arc::<TaskHandle>::default();
    self.0.lock().expect("lock").push(HeldTask { delay, repeats, task, handle: handle.clone() });
    Ok(handle)
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(delay, false, task)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(initial_delay, true, task)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.hold(initial_delay, true, task)
  }

  fn max_frequency(&self) -> f64 {
    100.0
  }
}
