// SPDX-License-Identifier: Apache-2.0
use crate::valid_oid;
pub struct Evidence<'a> {
  pub number: u64,
  pub state: &'a str,
  pub target: &'a str,
  pub head: &'a str,
  pub commit: &'a str,
  pub merge: &'a str,
  pub base: &'a str,
  pub main: &'a str,
}
impl Evidence<'_> {
  pub fn matches(&self, n: u64, head: &str, merge: &str, base: &str) -> bool {
    self.number == n
      && self.state == "OPEN"
      && self.target == "main"
      && self.head == head
      && self.commit == head
      && self.merge == merge
      && self.base == base
      && self.main == base
      && valid_oid(base)
  }
}
