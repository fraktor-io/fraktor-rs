/// Marks shard `shard` as holding a selected spec.
fn mark(used: [bool; 7], shard: u8) -> [bool; 7] {
  let mut used = used;
  if shard < 7 {
    used[shard as usize] = true;
  }
  used
}

/// `empty_shards`: the shards (0-based) with no selected spec. `shards` holds
/// the shard of each registered spec and `selected[i]` tells whether the
/// action selected spec `i`. No shard is empty when every spec is selected,
/// which covers the action's fallback to all specs.
pub fn empty_shards(shards: &[u8], selected: &[bool]) -> [bool; 7] {
  let mut used = [false, false, false, false, false, false, false];
  let mut every = true;
  let mut i = 0;
  while i < shards.len() {
    if selected[i] {
      used = mark(used, shards[i]);
    } else {
      every = false;
    }
    i += 1;
  }
  if every {
    [false, false, false, false, false, false, false]
  } else {
    [!used[0], !used[1], !used[2], !used[3], !used[4], !used[5], !used[6]]
  }
}
