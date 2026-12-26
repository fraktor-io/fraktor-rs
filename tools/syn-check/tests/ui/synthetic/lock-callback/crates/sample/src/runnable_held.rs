// #2617：ロックを持ったまま `Runnable` を走らせる、または落とす形。
use core::mem;
use std::collections::VecDeque;

use fraktor_actor_port::Runnable;
use spin::Mutex;

type Task = Runnable;

struct State {
  current: Option<Task>,
  tagged: (usize, Runnable),
}

pub struct Job {
  task: Runnable,
  state: Mutex<State>,
  cell: LockCell<VecDeque<Runnable>>,
}

impl Job {
  pub fn run_argument(&self, task: Runnable) {
    let _state = self.state.lock();
    task.run();
  }

  pub fn run_by_path(&self, task: Runnable) {
    let _state = self.state.lock();
    Runnable::run(task);
  }

  pub fn run_field(self, gate: Mutex<()>) {
    let _gate = gate.lock();
    self.task.run();
  }

  pub fn run_in_a_section(&self, task: Task) {
    self.cell.with(move |_tasks| task.run());
  }

  pub fn drop_argument(&self, task: Runnable) {
    let _state = self.state.lock();
    drop(task);
  }

  pub fn drop_a_container(&self, tasks: Vec<Option<Runnable>>) {
    let _state = self.state.lock();
    mem::drop(tasks);
  }

  pub fn drop_field(self, gate: Mutex<()>) {
    let _gate = gate.lock();
    drop(self.task);
  }

  pub fn drop_in_a_section(&self, task: Runnable) {
    self.cell.with(|tasks| {
      if tasks.is_empty() {
        tasks.push_back(task);
      } else {
        drop(task);
      }
    });
  }

  pub fn replace(&self, task: Runnable) {
    let mut state = self.state.lock();
    state.current = Some(task);
  }

  pub fn replace_in_a_tuple(&self, task: Runnable) {
    let mut state = self.state.lock();
    state.tagged = (1, task);
  }

  pub fn drop_on_one_path_of_a_section(&self, task: Runnable) {
    self.cell.with(move |tasks| {
      if tasks.is_empty() {
        tasks.push_back(task);
      }
    });
  }
}
