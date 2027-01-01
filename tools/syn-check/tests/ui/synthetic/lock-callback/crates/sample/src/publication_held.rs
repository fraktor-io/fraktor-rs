// A log entry or an event that is published under a lock reaches subscribers and reporters of the user there.
use spin::Mutex;

pub struct Reporter {
  state: Mutex<u32>,
  cell: LockCell<u32>,
  stream: EventStream,
}

impl Reporter {
  pub fn under_a_guard(&self, event: Event) {
    let mut state = self.state.lock();
    *state += 1;
    self.stream.publish(event); // reported
  }

  pub fn through_a_path(&self, event: Event) {
    let state = self.state.lock();
    EventStream::publish(&self.stream, event); // reported
  }

  pub fn in_the_head(&self, executor: &dyn TaskExecutor) {
    match *self.state.lock() {
      | 0 => executor.report_failure(None), // reported
      | _ => {},
    }
  }

  pub fn in_a_section(&self, error: Error) {
    self.cell.with(|state| {
      *state += 1;
      self.stream.report_dispatch_failure(error); // reported
    });
  }

  pub fn in_a_section_through_a_path(&self, error: Error) {
    self.cell.with(|_| report_failure(error)); // reported
  }
}
