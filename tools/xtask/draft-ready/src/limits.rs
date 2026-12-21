// SPDX-License-Identifier: Apache-2.0

#[derive(Clone, Copy, Debug)]
pub struct Limits<'a> {
  pub raw_cap: &'a str,
  pub raw_max_queued: &'a str,
  pub queued_heavy_runs: Option<u32>,
}
