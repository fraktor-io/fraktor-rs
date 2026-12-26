// #2617：ロックを持ったまま `Runnable` を走らせる、または落とす形。
use core::mem;
use std::collections::VecDeque;

use fraktor_actor_port::Runnable;
use spin::Mutex;

type Task = Runnable;

struct State {
  tasks: VecDeque<Task>,
  current: Option<Runnable>,
}

pub struct Queue {
  state: Mutex<State>,
  cell: LockCell<VecDeque<Runnable>>,
}

impl Queue {
  pub fn run_argument(&self, task: Runnable) {
    let _state = self.state.lock();
    task.run();
  }

  pub fn run_taken(&self) {
    let mut state = self.state.lock();
    if let Some(task) = state.tasks.pop_front() {
      task.run();
    }
  }

  pub fn run_under_a_temporary_guard(&self) {
    while let Some(task) = self.state.lock().tasks.pop_front() {
      task.run();
    }
  }

  pub fn run_the_drained(&self) {
    let mut state = self.state.lock();
    for task in state.tasks.drain(..) {
      task.run();
    }
  }

  pub fn run_in_a_section(&self) {
    self.cell.with(|tasks| {
      if let Some(task) = tasks.pop_front() {
        task.run();
      }
    });
  }

  pub fn drop_argument(&self, task: Runnable) {
    let _state = self.state.lock();
    drop(task);
  }

  pub fn drop_taken(&self) {
    let mut state = self.state.lock();
    match state.current.take() {
      | Some(task) => mem::drop(task),
      | None => {},
    }
  }

  pub fn drop_a_new_one(&self) {
    let _state = self.state.lock();
    let task = Runnable::new(|| {});
    drop(task);
  }

  pub fn discard(&self) {
    self.state.lock().tasks.pop_front();
  }

  pub fn discard_with_a_wildcard(&self) {
    let mut state = self.state.lock();
    let _ = state.current.take();
  }

  pub fn clear(&self) {
    let mut state = self.state.lock();
    state.tasks.clear();
  }

  pub fn replace(&self, task: Runnable) {
    let mut state = self.state.lock();
    state.current = Some(task);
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

  pub fn drop_on_one_path_of_a_section(&self, task: Runnable) {
    self.cell.with(move |tasks| {
      if tasks.is_empty() {
        tasks.push_back(task);
      }
    });
  }
}
