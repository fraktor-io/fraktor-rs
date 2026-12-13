/// The running state of the goal completion in `rollup.py --goal`, folded over
/// the goal's member nodes one at a time.
#[derive(Clone, Copy, Debug)]
pub struct GoalTally {
  pub members: u32,
  pub pending: u32,
}

impl GoalTally {
  pub fn start() -> GoalTally {
    GoalTally { members: 0, pending: 0 }
  }

  /// Adds one member. It is pending unless `rollup.is_done` holds and its
  /// retirement and lineage records have no problem.
  pub fn add(self, done: bool, lineage_ok: bool) -> GoalTally {
    let pending = if done && lineage_ok { self.pending } else { self.pending.saturating_add(1) };
    GoalTally { members: self.members.saturating_add(1), pending }
  }

  /// The goal is complete: it has a member and none is pending.
  pub fn is_complete(self) -> bool {
    self.members > 0 && self.pending == 0
  }
}
