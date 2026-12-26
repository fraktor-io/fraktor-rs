// #2617：`Runnable` をガードの外で走らせるか落とす形と、参照だけを落とす形。
use std::collections::VecDeque;

use fraktor_actor_port::Runnable;
use spin::Mutex;

type Borrowed<'a, T> = Vec<&'a T>;

struct State<'a> {
  current: Option<Runnable>,
  seen: Vec<&'a Runnable>,
  last: Option<&'a Runnable>,
  aliased: Borrowed<'a, Runnable>,
}

struct Server {
  open: bool,
}

pub struct Queue<'a> {
  state: Mutex<State<'a>>,
  cell: LockCell<VecDeque<Runnable>>,
}

impl<'a> Queue<'a> {
  pub fn run_after_the_drop(&self, task: Runnable) {
    let state = self.state.lock();
    drop(state);
    task.run();
  }

  pub fn drop_after_the_block(&self, task: Runnable) {
    {
      let _state = self.state.lock();
    }
    drop(task);
  }

  pub fn replace_and_drop_outside(&self, task: Runnable) {
    let old = self.state.lock().current.replace(task);
    drop(old);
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

  pub fn drop_borrowed(&self, tasks: Vec<&Runnable>, task: Option<&Runnable>, aliased: Borrowed<'_, Runnable>) {
    let _state = self.state.lock();
    drop(tasks);
    drop(task);
    drop(aliased);
  }

  pub fn drop_a_reference(&self, task: &Runnable) {
    let _state = self.state.lock();
    drop(task);
  }

  pub fn replace_borrowed(&self, task: &'a Runnable) {
    let mut state = self.state.lock();
    state.seen = Vec::new();
    state.last = Some(task);
    state.aliased = Vec::new();
  }

  pub fn drop_borrowed_in_a_section(&self, tasks: Vec<&Runnable>, task: Option<&Runnable>) {
    self.cell.with(move |_tasks| {
      drop(tasks);
      drop(task);
    });
  }

  pub fn another_run(&self, server: Server, name: String) {
    let _state = self.state.lock();
    server.run();
    drop(name);
  }

  pub fn a_bound_of_the_same_name<T: Runnable>(&self, other: T) {
    let _state = self.state.lock();
    drop(other);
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
