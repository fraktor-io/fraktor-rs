/// The `status` of a ledger node, reduced to the values the rules branch on.
#[derive(Clone, Copy, Debug)]
pub enum Status {
  Green,
  NotBuilt,
  DoNotPort,
  /// Any other value, a missing field included.
  Other,
}

impl Status {
  /// The statuses `rollup.DONE_STATUSES` counts towards a goal.
  pub fn counts_as_done(self) -> bool {
    match self {
      | Status::Green | Status::NotBuilt | Status::DoNotPort => true,
      | Status::Other => false,
    }
  }
}
