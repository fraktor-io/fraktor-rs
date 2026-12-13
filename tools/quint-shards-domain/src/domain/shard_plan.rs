/// Compares the shard entries of two splits from index `i` on.
fn same_from(planned: &[u8], mine: &[u8], i: usize) -> bool {
  let mut i = i;
  let mut same = true;
  while i < planned.len() {
    if planned[i] != mine[i] {
      same = false;
    }
    i += 1;
  }
  same
}

/// `validate`: a shard job accepts the detector's plan only when it decided
/// the same thing about checking every spec and made the same split.
pub fn agrees(planned_all: bool, planned: &[u8], mine_all: bool, mine: &[u8]) -> bool {
  planned_all == mine_all && planned.len() == mine.len() && same_from(planned, mine, 0)
}
