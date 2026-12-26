// SPDX-License-Identifier: Apache-2.0

#[cfg(test)]
#[path = "address_authority_generator_test.rs"]
mod tests;

use super::AddressAuthorityInput;
use crate::rng::SplitMix64;

const PROTOCOLS: [&str; 7] = ["pekko", "akka", "PEKKO", "", "a+b.c-d", "pekko.tcp", "pékkö"];
const USER_INFOS: [&str; 7] = ["sys", "my_sys", "", "a-b_0", "System1", "sys.dot", "café"];
const BOUNDARY_PORTS: [u16; 7] = [0, 1, 80, 2552, 25520, 65534, 65535];

const HOST_BOUNDARIES: [&str; 26] = [
  "",
  ".",
  "_",
  "_.",
  "._",
  "..",
  ".._",
  "_..",
  "a",
  "a_",
  "_a",
  "a_b",
  "a_b.",
  "a_b.c",
  "a.b_c",
  "a_b.c_d",
  "a_b.c_d.",
  "a_b-c",
  "a_b/c",
  "host^name",
  "host`name",
  "127.0.0.1",
  "[::1]",
  "[fe80::1%eth_0]",
  "host_é",
  "host_é.example",
];

/// Deterministic parse-boundary generator for `Address`.
///
/// Draws authority inputs just inside, on, and just outside every catalogued bound:
/// authority pairing (`(None, None)`, `(Some, Some)`, `(Some, None)`, `(None, Some)`),
/// final dot-separated host label underscore checks (`'.'` = `0x2E`, `'_'` = `0x5F`,
/// adjacent bytes `'-'`/`'/'`/`'^'`/``'`'``), port bounds (`0`, `1`, `65534`, `65535`),
/// IPv4/IPv6/Unicode hosts, and protocol/system edge values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AddressAuthorityGenerator;

impl AddressAuthorityGenerator {
  /// Returns a fixed deterministic corpus covering every catalogued boundary.
  #[must_use]
  pub fn boundary_corpus() -> Vec<AddressAuthorityInput> {
    let mut items = Vec::new();
    for host in HOST_BOUNDARIES {
      items.push(AddressAuthorityInput::new("pekko", host, None, None));
      items.push(AddressAuthorityInput::new("pekko", host, Some("sys".to_owned()), Some(2552)));
      items.push(AddressAuthorityInput::new("pekko", host, Some("sys".to_owned()), None));
      items.push(AddressAuthorityInput::new("pekko", host, None, Some(2552)));
    }
    for port in BOUNDARY_PORTS {
      items.push(AddressAuthorityInput::new("pekko", "host.example", Some("sys".to_owned()), Some(port)));
      items.push(AddressAuthorityInput::new("pekko", "host_bad", Some("sys".to_owned()), Some(port)));
    }
    for protocol in PROTOCOLS {
      items.push(AddressAuthorityInput::new(protocol, "sys_local", None, None));
      items.push(AddressAuthorityInput::new(protocol, "host.example", Some("sys".to_owned()), Some(0)));
    }
    items
  }

  /// Generates one boundary-biased `AddressAuthorityInput` from `rng`.
  ///
  /// # Panics
  ///
  /// Never in practice: the lists it chooses from are constants with at least one entry.
  #[must_use]
  pub fn generate(rng: &mut SplitMix64) -> AddressAuthorityInput {
    let protocol = (*rng.choose(&PROTOCOLS).expect("non-empty protocols")).to_owned();
    let host = match rng.next_usize(6) {
      | 0 | 1 => (*rng.choose(&HOST_BOUNDARIES).expect("non-empty host boundaries")).to_owned(),
      | 2 => draw_dotted_labels(rng, true),
      | 3 => draw_dotted_labels(rng, false),
      | 4 => draw_adjacent_delimiter_host(rng),
      | _ => draw_unicode_or_ipv6_host(rng),
    };
    let (user_info, port) = draw_authority_pair(rng);
    AddressAuthorityInput::new(protocol, host, user_info, port)
  }

  /// Generates a batch of `count` boundary-biased inputs.
  #[must_use]
  pub fn generate_batch(rng: &mut SplitMix64, count: usize) -> Vec<AddressAuthorityInput> {
    (0..count).map(|_| Self::generate(rng)).collect()
  }
}

fn draw_authority_pair(rng: &mut SplitMix64) -> (Option<String>, Option<u16>) {
  let user = (*rng.choose(&USER_INFOS).expect("non-empty user infos")).to_owned();
  let port = if rng.chance_percent(70) {
    *rng.choose(&BOUNDARY_PORTS).expect("non-empty boundary ports")
  } else {
    rng.next_u64_below(u64::from(u16::MAX) + 1) as u16
  };
  match rng.next_usize(10) {
    | 0..=4 => (Some(user), Some(port)),
    | 5..=6 => (None, None),
    | 7..=8 => (Some(user), None),
    | _ => (None, Some(port)),
  }
}

fn draw_dotted_labels(rng: &mut SplitMix64, underscore_in_final: bool) -> String {
  let label_count = rng.next_usize(4) + 1;
  let mut labels = Vec::with_capacity(label_count);
  for index in 0..label_count {
    let is_final = index + 1 == label_count;
    let include_underscore = (is_final && underscore_in_final) || (!is_final && rng.chance_percent(45));
    labels.push(draw_label(rng, include_underscore));
  }
  let mut host = labels.join(".");
  if !underscore_in_final && rng.chance_percent(30) {
    host.push('.');
  }
  host
}

fn draw_label(rng: &mut SplitMix64, include_underscore: bool) -> String {
  let alphabet = ['a', 'b', '0', '9', '-', '^', '`'];
  let len = rng.next_usize(5) + 1;
  let mut chars: Vec<char> = (0..len).map(|_| *rng.choose(&alphabet).expect("non-empty alphabet")).collect();
  if include_underscore {
    let pos = rng.next_usize(chars.len());
    chars[pos] = '_';
  }
  chars.into_iter().collect()
}

fn draw_adjacent_delimiter_host(rng: &mut SplitMix64) -> String {
  let palette = ['.', '-', '/', '_', '^', '`', 'a', '1'];
  let len = rng.next_usize(10);
  (0..len).map(|_| *rng.choose(&palette).expect("non-empty palette")).collect()
}

fn draw_unicode_or_ipv6_host(rng: &mut SplitMix64) -> String {
  let choices = [
    "[::1]",
    "[fe80::1%eth0]",
    "[fe80::1%eth_0]",
    "[::ffff:127.0.0.1]",
    "例_え.jp",
    "例え.j_p",
    "café_host",
    "café_host.",
  ];
  (*rng.choose(&choices).expect("non-empty choices")).to_owned()
}
