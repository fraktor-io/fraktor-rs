// The same publications behind the lock.
use spin::Mutex;

pub struct Reporter {
  state: Mutex<u32>,
  cell: LockCell<u32>,
  stream: EventStream,
}

impl Reporter {
  pub fn behind_a_guard(&self, event: Event) {
    let mut state = self.state.lock();
    *state += 1;
    drop(state);
    self.stream.publish(event);
  }

  pub fn behind_the_head(&self, executor: &dyn TaskExecutor) {
    let state = *self.state.lock();
    match state {
      | 0 => executor.report_failure(None),
      | _ => {},
    }
  }

  pub fn behind_a_section(&self, error: Error) {
    self.cell.with(|state| *state += 1);
    self.stream.report_dispatch_failure(error);
  }
}
