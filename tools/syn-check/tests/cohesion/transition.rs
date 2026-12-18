// SPDX-License-Identifier: Apache-2.0
//! Infer the Quint action from consecutive filesystem and CLI observations.
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct State {
  leaves: [[i64; 2]; 2],
  caps: [i64; 2],
  shim: bool,
}

impl State {
  pub(super) fn read(observed: &Value) -> Self {
    let leaves = ["a", "b"].map(|dir| ["base", "fresh"].map(|key| observed[dir][key].as_i64().unwrap()));
    let caps = ["rowA", "rowB"].map(|key| observed[key].as_i64().unwrap());
    Self { leaves, caps, shim: observed["shim"].as_bool().unwrap() }
  }

  pub(super) fn event(self, previous: Option<Self>) -> &'static str {
    let Some(old) = previous else {
      assert_eq!(self, Self { leaves: [[6, 0], [0, 0]], caps: [6, 0], shim: false }, "invalid init state");
      return "init";
    };
    assert!(self.leaves[0][0] + self.leaves[1][0] <= 6 && self.leaves[0][1] + self.leaves[1][1] <= 2);
    match (self.leaves != old.leaves, self.caps != old.caps, self.shim != old.shim) {
      | (true, false, false) => self.leaf_event(old),
      | (false, true, false) => self.row_event(old),
      | (false, false, true) if self.shim => "addShim",
      | (false, false, true) => "removeShim",
      | _ => panic!("no single cohesion action takes {old:?} to {self:?}"),
    }
  }

  fn leaf_event(self, old: Self) -> &'static str {
    for i in 0..2 {
      let other = 1 - i;
      if self.leaves[other] == old.leaves[other] {
        let [base, fresh] = self.leaves[i];
        let [was_base, was_fresh] = old.leaves[i];
        return match (base - was_base, fresh - was_fresh) {
          | (1, 0) | (0, 1) => "addLeaf",
          | (-1, 0) | (0, -1) => "removeLeaf",
          | (1, -1) | (-1, 1) => "swapLeaf",
          | _ => panic!("invalid leaf change from {old:?} to {self:?}"),
        };
      }
      let merged = [0, 1].map(|k| old.leaves[0][k] + old.leaves[1][k]);
      if self.leaves[i] == [0, 0] && self.leaves[other] == merged {
        return "moveCluster";
      }
    }
    panic!("invalid cluster move from {old:?} to {self:?}")
  }

  fn row_event(self, old: Self) -> &'static str {
    let i = usize::from(self.caps[0] == old.caps[0]);
    assert_eq!(self.caps[1 - i], old.caps[1 - i], "two rows changed in one action");
    let count = self.leaves[i].iter().sum::<i64>();
    match (old.caps[i], self.caps[i]) {
      | (0, cap) if count > 5 && cap == count => "addRow",
      | (1.., 0) => "deleteRow",
      | (before @ 1..=7, cap) if cap == before + 1 => "raiseRow",
      | (before, cap) if count > 5 && cap == count && cap < before => "lowerRow",
      | _ => panic!("invalid row change from {old:?} to {self:?}"),
    }
  }
}
