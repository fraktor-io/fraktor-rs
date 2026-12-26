// #2617：`runnable_held.rs` の仕事を、ガードを落としてから走らせる、または落とす形。
use core::mem;
use std::collections::VecDeque;

use fraktor_actor_port::Runnable;
use spin::Mutex;

struct State {
  tasks: VecDeque<Runnable>,
  current: Option<Runnable>,
  names: Vec<String>,
  count: usize,
}

struct Server {
  open: bool,
}

pub struct Queue {
  state: Mutex<State>,
  cell: LockCell<VecDeque<Runnable>>,
  callers: LockCell<Vec<(usize, VecDeque<Runnable>)>>,
}

impl Queue {
  pub fn run_after_the_drop(&self, task: Runnable) {
    let state = self.state.lock();
    drop(state);
    task.run();
  }

  pub fn drop_after_the_drop(&self) {
    let mut state = self.state.lock();
    let task = state.current.take();
    drop(state);
    drop(task);
  }

  pub fn run_after_the_statement(&self) {
    let task = self.state.lock().tasks.pop_front();
    if let Some(task) = task {
      task.run();
    }
  }

  pub fn run_after_the_block(&self) {
    let tasks = {
      let mut state = self.state.lock();
      mem::take(&mut state.tasks)
    };
    for task in tasks {
      task.run();
    }
  }

  pub fn run_after_the_section(&self) {
    let task = self.cell.with(|tasks| tasks.pop_front());
    if let Some(task) = task {
      task.run();
    }
  }

  pub fn replace_and_drop_outside(&self, task: Runnable) {
    let old = self.state.lock().current.replace(task);
    drop(old);
  }

  pub fn store(&self, task: Runnable) {
    let mut state = self.state.lock();
    state.tasks.push_back(task);
    state.count = state.tasks.len();
    state.names.pop();
    state.names.clear();
  }

  pub fn hand_back(&self, task: Runnable) -> Option<Runnable> {
    self.cell.with(move |tasks| {
      if tasks.is_empty() {
        return Some(task);
      }
      tasks.push_back(task);
      None
    })
  }

  pub fn another_run(&self, server: Server, name: String) {
    let state = self.state.lock();
    server.run();
    drop(name);
    let task = state.count;
    drop(task);
  }

  pub fn next_of_a_caller(&self) -> Option<Runnable> {
    self.callers.with(|callers| {
      let next = callers[0].1.pop_front();
      if next.is_none() {
        callers.swap_remove(0);
      }
      next
    })
  }

  pub fn a_shadowed_task(&self, task: Runnable) -> Runnable {
    let _state = self.state.lock();
    {
      let task = 1;
      drop(task);
    }
    task
  }
}
