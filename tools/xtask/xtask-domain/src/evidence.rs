// SPDX-License-Identifier: Apache-2.0
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct RunBinding<'a> {
  pub event:   &'a str,
  pub base:    &'a str,
  pub head:    &'a str,
  pub source:  Option<&'a str>,
  pub parts:   u8,
  pub shards:  u8,
  pub run:     u64,
  pub attempt: u32,
  pub stage:   &'a str,
}

pub fn bound(a: RunBinding<'_>, b: RunBinding<'_>) -> bool {
  a == b
    && a.run != 0
    && a.attempt != 0
    && a.base != a.head
    && matches!((a.event, a.stage), ("pull_request", "ready" | "draft") | ("merge_group", "group"))
}
