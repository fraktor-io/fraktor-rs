// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Property-based tests of the DNS settings (#1127). Each property compares the
// port with a reference model written from Apache Pekko v2.0.0
// `io/dns/DnsSettings.scala` and `io/dns/CachePolicy.scala` over seeded random
// inputs. The models are not the production code: the name server split walks
// the lazy regular expression `(.*?)(?::(\d+))?` (DnsSettings.scala:173) from
// the left, and the settings model follows the field order of `class
// DnsSettings` (DnsSettings.scala:61-157). Mutated models check that the
// comparison rejects a wrong first failure for each `DnsSettingsError` variant.

use core::cell::Cell;
use core::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use core::slice;
use core::time::Duration;

use fraktor_actor_kernel::kernel::io::dns::settings::{
  CachePolicy, DnsSettings, DnsSettingsConfig, DnsSettingsError, DnsSettingsValues, NameserversSetting, NdotsSetting,
  SearchDomainsSetting, Ttl, TtlSetting,
};
use fraktor_actor_port::dns::{resolv_conf::ResolvConf, HostDnsConfiguration, NameserverAddressError};
use fraktor_actor_port::id::IdGeneratorPolicy;

const CASES: usize = 4096;
const FALLBACK_PORT: u16 = 53;
const LINE_TERMINATORS: [char; 5] = ['\n', '\r', '\u{0085}', '\u{2028}', '\u{2029}'];

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: usize) -> usize {
    (self.next_u64() % bound as u64) as usize
  }

  fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
    &items[self.below(items.len())]
  }
}

// The name server model (DnsSettings.scala:172-187).

fn model_parse(text: &str) -> Result<SocketAddr, NameserverAddressError> {
  if text.contains(LINE_TERMINATORS) {
    return Err(NameserverAddressError::Unparseable);
  }
  let (host, digits) = lazy_split(text);
  let port = match digits {
    | Some(digits) => model_port(digits)?,
    | None => FALLBACK_PORT,
  };
  let ip = model_host(host).ok_or(NameserverAddressError::UnsupportedHost)?;
  Ok(SocketAddr::new(ip.to_canonical(), port))
}

fn lazy_split(text: &str) -> (&str, Option<&str>) {
  for (index, _) in text.char_indices() {
    let digits = text[index..]
      .strip_prefix(':')
      .filter(|digits| !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit()));
    if digits.is_some() {
      return (&text[..index], digits);
    }
  }
  (text, None)
}

fn model_port(digits: &str) -> Result<u16, NameserverAddressError> {
  let value = digits.bytes().fold(0_u64, |acc, byte| (acc * 10 + u64::from(byte - b'0')).min(1 << 20));
  u16::try_from(value).map_err(|_| NameserverAddressError::InvalidPort)
}

fn model_host(host: &str) -> Option<IpAddr> {
  if host.len() >= 2 && host.starts_with('[') && host.ends_with(']') {
    return host[1..host.len() - 1].parse::<Ipv6Addr>().ok().map(IpAddr::V6);
  }
  let parts: Vec<&str> = host.split('.').collect();
  if parts.len() == 4 && parts.iter().all(|part| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit())) {
    let mut octets = [0_u8; 4];
    for (octet, part) in octets.iter_mut().zip(&parts) {
      let value = part.bytes().fold(0_u32, |acc, byte| (acc * 10 + u32::from(byte - b'0')).min(256));
      *octet = u8::try_from(value).ok()?;
    }
    return Some(IpAddr::V4(Ipv4Addr::from(octets)));
  }
  host.parse::<Ipv6Addr>().ok().map(IpAddr::V6)
}

const TOKENS: [&str; 26] = [
  "0",
  "1",
  "8",
  "53",
  "255",
  "256",
  "007",
  "65535",
  "65536",
  "4294967296",
  ".",
  ":",
  "::",
  "[",
  "]",
  "a",
  "ff",
  "ffff:",
  "x",
  " ",
  "\n",
  "\r",
  "\u{0085}",
  "\u{2028}",
  "::ffff:",
  "2001:db8",
];

fn token_text(rng: &mut SplitMix64) -> String {
  (0..1 + rng.below(9)).map(|_| *rng.pick(&TOKENS)).collect()
}

fn rendered_ipv4(rng: &mut SplitMix64, ip: Ipv4Addr) -> String {
  let parts: Vec<String> = ip.octets().iter().map(|octet| format!("{}{octet}", "0".repeat(rng.below(3)))).collect();
  parts.join(".")
}

fn rendered_address(rng: &mut SplitMix64) -> (String, SocketAddr) {
  let port = (rng.below(2) == 0).then(|| rng.next_u64() as u16);
  let (host, ip) = match rng.below(3) {
    | 0 => {
      let ip = Ipv4Addr::from(rng.next_u64() as u32);
      (rendered_ipv4(rng, ip), IpAddr::V4(ip))
    },
    | 1 => {
      let ip = Ipv6Addr::from((u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()));
      (format!("[{ip}]"), IpAddr::V6(ip))
    },
    | _ => {
      let ip = Ipv4Addr::from(rng.next_u64() as u32);
      (format!("[::ffff:{ip}]"), IpAddr::V4(ip))
    },
  };
  let text = port.map_or_else(|| host.clone(), |port| format!("{host}:{port}"));
  (text, SocketAddr::new(ip.to_canonical(), port.unwrap_or(FALLBACK_PORT)))
}

#[test]
fn rendered_numeric_addresses_parse_to_the_rendered_host_and_port() {
  let mut rng = SplitMix64::new(0x1127_0001);
  for _ in 0..CASES {
    let (text, expected) = rendered_address(&mut rng);
    assert_eq!(DnsSettings::parse_nameserver_address(&text), Ok(expected), "input {text:?}");
  }
}

#[test]
fn random_address_texts_match_the_pekko_regex_model() {
  let mut rng = SplitMix64::new(0x1127_0002);
  for _ in 0..CASES {
    let text = token_text(&mut rng);
    assert_eq!(DnsSettings::parse_nameserver_address(&text), model_parse(&text), "input {text:?}");
  }
}

#[test]
fn a_bare_ipv6_address_ending_in_decimal_digits_splits_at_its_last_colon() {
  let mut rng = SplitMix64::new(0x1127_0003);
  for _ in 0..CASES {
    let ip = Ipv6Addr::from((u128::from(rng.next_u64()) << 64) | u128::from(rng.next_u64()));
    let text = format!("{ip}:{}", rng.below(100_000));
    assert_eq!(DnsSettings::parse_nameserver_address(&text), model_parse(&text), "input {text:?}");
  }
}

// `Ttl.fromPositive` (CachePolicy.scala:47-52).

#[test]
fn ttl_from_positive_accepts_exactly_the_non_zero_durations_unchanged() {
  let mut rng = SplitMix64::new(0x1127_0004);
  for _ in 0..CASES {
    let secs = if rng.below(2) == 0 { 0 } else { rng.next_u64() };
    let nanos = if rng.below(2) == 0 { 0 } else { rng.below(1_000_000_000) as u32 };
    let duration = Duration::new(secs, nanos);
    let result = Ttl::from_positive(duration);
    assert_eq!(result.is_ok(), !duration.is_zero(), "duration {duration:?}");
    if let Ok(ttl) = result {
      assert_eq!(ttl.value(), duration, "duration {duration:?}");
    }
  }
}

// The settings model (DnsSettings.scala:61-157).

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  None,
  SkipsInvalidNameservers,
  AcceptsAnEmptyNameserverList,
  AcceptsAnEmptyHostList,
  AcceptsNegativeNdots,
  ReadsAZeroTtlAsNever,
  IgnoresIdPolicyCase,
  ChecksNdotsBeforeTheTtls,
}

#[derive(Debug, PartialEq)]
struct Resolved {
  name_servers: Vec<SocketAddr>,
  resolve_timeout: Duration,
  positive: CachePolicy,
  negative: CachePolicy,
  search_domains: Vec<String>,
  ndots: i32,
  id_generator_policy: IdGeneratorPolicy,
}

type Outcome = Result<Resolved, DnsSettingsError>;

#[derive(Debug)]
struct SettingsCase {
  config: DnsSettingsConfig,
  host_servers: Option<Vec<SocketAddr>>,
  resolv_conf: Option<ResolvConf>,
}

struct CountingHost<'a> {
  case: &'a SettingsCase,
  name_server_reads: Cell<usize>,
  resolv_conf_reads: Cell<usize>,
}

impl HostDnsConfiguration for CountingHost<'_> {
  fn name_servers(&self) -> Option<Vec<SocketAddr>> {
    self.name_server_reads.set(self.name_server_reads.get() + 1);
    self.case.host_servers.clone()
  }

  fn resolv_conf(&self) -> Option<ResolvConf> {
    self.resolv_conf_reads.set(self.resolv_conf_reads.get() + 1);
    self.case.resolv_conf.clone()
  }
}

fn model_nameservers(case: &SettingsCase, mutant: Mutant) -> Result<Vec<SocketAddr>, DnsSettingsError> {
  let parse_all = |texts: &[String]| -> Result<Vec<SocketAddr>, DnsSettingsError> {
    if mutant == Mutant::SkipsInvalidNameservers {
      return Ok(texts.iter().filter_map(|text| model_parse(text).ok()).collect());
    }
    texts.iter().map(|text| model_parse(text).map_err(DnsSettingsError::InvalidNameserver)).collect()
  };
  match case.config.nameservers() {
    | NameserversSetting::Default => match &case.host_servers {
      | Some(servers) if !servers.is_empty() || mutant == Mutant::AcceptsAnEmptyHostList => Ok(servers.clone()),
      | _ => Err(DnsSettingsError::UnableToDetermineDefaultNameservers),
    },
    | NameserversSetting::Single(text) => parse_all(slice::from_ref(text)),
    | NameserversSetting::List(texts) if texts.is_empty() && mutant != Mutant::AcceptsAnEmptyNameserverList => {
      Err(DnsSettingsError::EmptyNameservers)
    },
    | NameserversSetting::List(texts) => parse_all(texts),
  }
}

fn model_ttl(setting: TtlSetting, mutant: Mutant) -> Result<CachePolicy, DnsSettingsError> {
  match setting {
    | TtlSetting::Forever => Ok(CachePolicy::Forever),
    | TtlSetting::Never => Ok(CachePolicy::Never),
    | TtlSetting::Duration(duration) if duration.is_zero() && mutant == Mutant::ReadsAZeroTtlAsNever => {
      Ok(CachePolicy::Never)
    },
    | TtlSetting::Duration(duration) => {
      Ttl::from_positive(duration).map(CachePolicy::Ttl).map_err(|_| DnsSettingsError::NonPositiveTtl)
    },
  }
}

fn model_ndots(case: &SettingsCase, mutant: Mutant) -> Result<i32, DnsSettingsError> {
  match case.config.ndots() {
    | NdotsSetting::Default => Ok(case.resolv_conf.as_ref().map_or(1, ResolvConf::ndots)),
    | NdotsSetting::Value(value) if value < 0 && mutant != Mutant::AcceptsNegativeNdots => {
      Err(DnsSettingsError::NegativeNdots)
    },
    | NdotsSetting::Value(value) => Ok(value),
  }
}

fn model_search_domains(case: &SettingsCase) -> Vec<String> {
  match case.config.search_domains() {
    | SearchDomainsSetting::Default => case.resolv_conf.as_ref().map_or_else(Vec::new, |conf| conf.search().to_vec()),
    | SearchDomainsSetting::Single(text) => vec![text.clone()],
    | SearchDomainsSetting::List(texts) => texts.clone(),
  }
}

fn model_id_policy(text: &str, mutant: Mutant) -> Result<IdGeneratorPolicy, DnsSettingsError> {
  let text = if mutant == Mutant::IgnoresIdPolicyCase { text.to_ascii_lowercase() } else { text.to_string() };
  match text.as_str() {
    | "thread-local-random" => Ok(IdGeneratorPolicy::ThreadLocalRandom),
    | "secure-random" => Ok(IdGeneratorPolicy::SecureRandom),
    | "" | "enhanced-double-hash-random" => Ok(IdGeneratorPolicy::EnhancedDoubleHashRandom),
    | _ => Err(DnsSettingsError::InvalidIdGeneratorPolicy),
  }
}

fn model_settings(case: &SettingsCase, mutant: Mutant) -> Outcome {
  let config = &case.config;
  let name_servers = model_nameservers(case, mutant)?;
  if mutant == Mutant::ChecksNdotsBeforeTheTtls {
    model_ndots(case, mutant)?;
  }
  let positive = model_ttl(config.positive_ttl(), mutant)?;
  let negative = model_ttl(config.negative_ttl(), mutant)?;
  let search_domains = model_search_domains(case);
  let ndots = model_ndots(case, mutant)?;
  let id_generator_policy = model_id_policy(config.id_generator_policy(), mutant)?;
  Ok(Resolved {
    name_servers,
    resolve_timeout: config.resolve_timeout(),
    positive,
    negative,
    search_domains,
    ndots,
    id_generator_policy,
  })
}

fn production_settings(host: &CountingHost<'_>) -> Outcome {
  DnsSettingsValues::new(&host.case.config, host).map(|values| Resolved {
    name_servers: values.name_servers().to_vec(),
    resolve_timeout: values.resolve_timeout(),
    positive: values.positive_cache_policy(),
    negative: values.negative_cache_policy(),
    search_domains: values.search_domains().to_vec(),
    ndots: values.ndots(),
    id_generator_policy: values.id_generator_policy(),
  })
}

const NAMESERVER_TEXTS: [&str; 8] =
  ["192.0.2.53", "[2001:db8::53]:5353", "8.8.8.8:153", "0010.0.0.1", "example.com", "8.8.8.8:65536", "", "1.2.3.4\n"];
const DOMAINS: [&str; 3] = ["a.example", "b.example", "c.example"];
const ID_POLICIES: [&str; 6] =
  ["thread-local-random", "secure-random", "", "enhanced-double-hash-random", "Secure-Random", "random"];

fn texts(rng: &mut SplitMix64, pool: &[&str], max_len: usize) -> Vec<String> {
  (0..rng.below(max_len + 1)).map(|_| rng.pick(pool).to_string()).collect()
}

fn nameservers_setting(rng: &mut SplitMix64) -> NameserversSetting {
  match rng.below(3) {
    | 0 => NameserversSetting::Default,
    | 1 => NameserversSetting::Single(rng.pick(&NAMESERVER_TEXTS).to_string()),
    | _ => NameserversSetting::List(texts(rng, &NAMESERVER_TEXTS, 3)),
  }
}

fn search_domains_setting(rng: &mut SplitMix64) -> SearchDomainsSetting {
  match rng.below(3) {
    | 0 => SearchDomainsSetting::Default,
    | 1 => SearchDomainsSetting::Single(rng.pick(&DOMAINS).to_string()),
    | _ => SearchDomainsSetting::List(texts(rng, &DOMAINS, 3)),
  }
}

fn ndots(rng: &mut SplitMix64) -> i32 {
  rng.below(7) as i32 - 2
}

fn ttl_setting(rng: &mut SplitMix64) -> TtlSetting {
  match rng.below(4) {
    | 0 => TtlSetting::Forever,
    | 1 => TtlSetting::Never,
    | 2 => TtlSetting::Duration(Duration::ZERO),
    | _ => TtlSetting::Duration(Duration::from_millis(1 + rng.next_u64() % 100_000)),
  }
}

fn host_servers(rng: &mut SplitMix64) -> Option<Vec<SocketAddr>> {
  let server = SocketAddr::new(IpAddr::V4(Ipv4Addr::from(rng.next_u64() as u32)), rng.next_u64() as u16);
  match rng.below(3) {
    | 0 => None,
    | 1 => Some(Vec::new()),
    | _ => Some(vec![server]),
  }
}

fn settings_case(rng: &mut SplitMix64) -> SettingsCase {
  let config = DnsSettingsConfig::new(
    nameservers_setting(rng),
    Duration::from_millis(rng.next_u64() % 10_000),
    search_domains_setting(rng),
    if rng.below(2) == 0 { NdotsSetting::Default } else { NdotsSetting::Value(ndots(rng)) },
    ttl_setting(rng),
    ttl_setting(rng),
    *rng.pick(&ID_POLICIES),
  );
  let resolv_conf = (rng.below(2) == 0).then(|| ResolvConf::new(texts(rng, &DOMAINS, 2), ndots(rng)));
  SettingsCase { config, host_servers: host_servers(rng), resolv_conf }
}

fn settings_cases() -> Vec<SettingsCase> {
  let mut rng = SplitMix64::new(0x1127_0005);
  (0..CASES).map(|_| settings_case(&mut rng)).collect()
}

#[derive(Debug)]
struct Mismatch {
  case: usize,
  field: &'static str,
  expected: Outcome,
  actual: Outcome,
}

fn differing_field(expected: &Outcome, actual: &Outcome) -> Option<&'static str> {
  let (Ok(expected), Ok(actual)) = (expected, actual) else {
    return (expected != actual).then_some("result");
  };
  [
    ("name_servers", expected.name_servers != actual.name_servers),
    ("resolve_timeout", expected.resolve_timeout != actual.resolve_timeout),
    ("positive_cache_policy", expected.positive != actual.positive),
    ("negative_cache_policy", expected.negative != actual.negative),
    ("search_domains", expected.search_domains != actual.search_domains),
    ("ndots", expected.ndots != actual.ndots),
    ("id_generator_policy", expected.id_generator_policy != actual.id_generator_policy),
  ]
  .into_iter()
  .find_map(|(field, differs)| differs.then_some(field))
}

fn first_mismatch(cases: &[SettingsCase], mutant: Mutant) -> Option<Mismatch> {
  cases.iter().enumerate().find_map(|(case, settings)| {
    let host = CountingHost { case: settings, name_server_reads: Cell::new(0), resolv_conf_reads: Cell::new(0) };
    let expected = model_settings(settings, mutant);
    let actual = production_settings(&host);
    differing_field(&expected, &actual).map(|field| Mismatch { case, field, expected, actual })
  })
}

fn error_name(outcome: &Outcome) -> &'static str {
  match outcome {
    | Ok(_) => "Ok",
    | Err(DnsSettingsError::InvalidNameserver(_)) => "InvalidNameserver",
    | Err(DnsSettingsError::EmptyNameservers) => "EmptyNameservers",
    | Err(DnsSettingsError::UnableToDetermineDefaultNameservers) => "UnableToDetermineDefaultNameservers",
    | Err(DnsSettingsError::NegativeNdots) => "NegativeNdots",
    | Err(DnsSettingsError::NonPositiveTtl) => "NonPositiveTtl",
    | Err(DnsSettingsError::InvalidIdGeneratorPolicy) => "InvalidIdGeneratorPolicy",
  }
}

#[test]
fn dns_settings_values_match_the_pekko_field_order_model() {
  for (index, case) in settings_cases().iter().enumerate() {
    let host = CountingHost { case, name_server_reads: Cell::new(0), resolv_conf_reads: Cell::new(0) };
    let expected = model_settings(case, Mutant::None);
    let actual = production_settings(&host);
    let field = differing_field(&expected, &actual);
    assert_eq!(field, None, "case {index} {case:?}: expected {expected:?}, actual {actual:?}");
    let reads_names = matches!(case.config.nameservers(), NameserversSetting::Default);
    assert_eq!(host.name_server_reads.get(), usize::from(reads_names), "case {index}: host name server reads");
    let may_read_conf =
      case.config.search_domains() == &SearchDomainsSetting::Default || case.config.ndots() == NdotsSetting::Default;
    assert!(host.resolv_conf_reads.get() <= usize::from(may_read_conf), "case {index}: resolv.conf reads");
  }
}

#[test]
fn each_mutated_model_is_rejected_on_the_first_failure_it_changes() {
  let cases = settings_cases();
  let controls = [
    (Mutant::SkipsInvalidNameservers, "InvalidNameserver"),
    (Mutant::AcceptsAnEmptyNameserverList, "EmptyNameservers"),
    (Mutant::AcceptsAnEmptyHostList, "UnableToDetermineDefaultNameservers"),
    (Mutant::AcceptsNegativeNdots, "NegativeNdots"),
    (Mutant::ReadsAZeroTtlAsNever, "NonPositiveTtl"),
    (Mutant::IgnoresIdPolicyCase, "InvalidIdGeneratorPolicy"),
    (Mutant::ChecksNdotsBeforeTheTtls, "NonPositiveTtl"),
  ];
  for (mutant, production_error) in controls {
    let mismatch = first_mismatch(&cases, mutant).unwrap_or_else(|| panic!("{mutant:?}: no case tells it apart"));
    assert_eq!(mismatch.field, "result", "{mutant:?}: field of case {}", mismatch.case);
    assert_eq!(
      error_name(&mismatch.actual),
      production_error,
      "{mutant:?}: case {} expected {:?}, actual {:?}",
      mismatch.case,
      mismatch.expected,
      mismatch.actual
    );
  }
}
