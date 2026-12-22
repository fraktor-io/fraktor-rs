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
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the Address contract of actor_address.qnt through both crates.

use alloc::{
  borrow::ToOwned,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use std::{
  hash::{BuildHasher, BuildHasherDefault, DefaultHasher},
  panic::catch_unwind,
};

use fraktor_actor_kernel_domain::actor::Address;
use itf::from_str;
use serde::Deserialize;

use super::{AddressDisplay, AddressFromUriString};
use crate::kernel::actor::actor_path::ActorPath;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Parts {
  protocol: String,
  system: String,
  host: Vec<String>,
  port: Vec<u16>,
}

impl Parts {
  fn make(&self) -> Address {
    assert!(self.host.len() <= 1 && self.port.len() <= 1);
    Address::with_optional_host_port(
      &self.protocol,
      &self.system,
      self.host.first().map(String::as_str),
      self.port.first().copied(),
    )
  }

  fn read(address: &Address) -> Self {
    Self {
      protocol: address.protocol().to_owned(),
      system: address.system().to_owned(),
      host: address.host().map(str::to_owned).into_iter().collect(),
      port: address.port().into_iter().collect(),
    }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Inspection {
  name: String,
  creation: String,
  input: Parts,
  address: Parts,
  local: bool,
  global: bool,
  invalid_host: bool,
  uri: String,
  host_port: String,
}

impl Inspection {
  fn replay(&self) -> Self {
    let address = match self.creation.as_str() {
      | "local" => Address::new(&self.input.protocol, &self.input.system),
      | "remote" => {
        Address::with_host_port(&self.input.protocol, &self.input.system, &self.input.host[0], self.input.port[0])
      },
      | "optional" => self.input.make(),
      | unknown => panic!("unknown Address constructor: {unknown}"),
    };
    let clone = address.clone();
    let hasher = BuildHasherDefault::<DefaultHasher>::default();
    assert_eq!(address, clone);
    assert_eq!(hasher.hash_one(&address), hasher.hash_one(&clone));
    let display = AddressDisplay::new(&address);
    let invalid_host = address.has_invalid_host_characters();
    assert_eq!(catch_unwind(|| address.check_host_characters()).is_err(), invalid_host);
    Self {
      address: Parts::read(&address),
      local: address.has_local_scope(),
      global: address.has_global_scope(),
      invalid_host,
      uri: display.to_string(),
      host_port: display.host_port(),
      ..self.clone()
    }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Comparison {
  name: String,
  left: Parts,
  right: Parts,
  order: i8,
  equal: bool,
}

impl Comparison {
  fn replay(&self) -> Self {
    let left = self.left.make();
    let right = self.right.make();
    let order = left.cmp(&right);
    assert_eq!(left.partial_cmp(&right), Some(order));
    assert_eq!(right.cmp(&left), order.reverse());
    Self { order: order as i8, equal: left == right, ..self.clone() }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Parsing {
  name: String,
  input: Vec<String>,
  address: Vec<Parts>,
  actor_path: bool,
}

impl Parsing {
  fn replay(&self) -> Self {
    assert!(self.input.len() <= 1);
    let input = self.input.first().map(String::as_str);
    let parsed = AddressFromUriString::try_apply_optional(input);
    if let Some(uri) = input {
      assert_eq!(AddressFromUriString::try_apply(uri), parsed);
      let applied = catch_unwind(|| AddressFromUriString::apply(uri));
      match &parsed {
        | Some(address) => assert_eq!(applied.expect("accepted URI parses"), *address),
        | None => assert!(applied.is_err(), "apply accepted {uri}"),
      }
      if self.actor_path {
        let path = ActorPath::from_string(uri).expect("path parses with the same authority");
        assert_eq!(Some(path.root().address()), parsed.as_ref());
      }
    }
    Self { address: parsed.as_ref().map(Parts::read).into_iter().collect(), ..self.clone() }
  }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct ParsedPath {
  name: String,
  uri: String,
  valid: bool,
  uid: i32,
  serialization: String,
}

impl ParsedPath {
  fn replay(&self) -> Self {
    match ActorPath::from_string(&self.uri) {
      | Some(path) => {
        Self { valid: true, uid: path.uid(), serialization: path.to_serialization_format(), ..self.clone() }
      },
      | None => Self { valid: false, uid: 0, serialization: String::new(), ..self.clone() },
    }
  }
}

#[derive(Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Observation {
  Idle,
  Inspected(Inspection),
  Compared(Comparison),
  Parsed(Parsing),
  ParsedPath(ParsedPath),
}

impl Observation {
  fn replay(&self) -> Self {
    match self {
      | Self::Idle => Self::Idle,
      | Self::Inspected(inspection) => Self::Inspected(inspection.replay()),
      | Self::Compared(comparison) => Self::Compared(comparison.replay()),
      | Self::Parsed(parsing) => Self::Parsed(parsing.replay()),
      | Self::ParsedPath(parsed_path) => Self::ParsedPath(parsed_path.replay()),
    }
  }
}

#[derive(Deserialize)]
struct Step {
  action: String,
  observed: Observation,
}

#[derive(Debug)]
struct Difference {
  action: String,
  expected: Observation,
  actual: Observation,
}

fn first_difference(steps: Vec<Step>) -> Option<Difference> {
  assert!(steps.len() > 1);
  for Step { action, observed } in steps {
    let actual = observed.replay();
    if actual != observed {
      return Some(Difference { action, expected: observed, actual });
    }
  }
  None
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SuccessfulRuns {
  constructions_test: Vec<Step>,
  comparisons_test: Vec<Step>,
  authority_test: Vec<Step>,
  actor_path_uid_test: Vec<Step>,
}

#[test]
fn address_replays_quint_observations() {
  let runs: SuccessfulRuns = from_str(include_str!("actor_address_traces.json")).expect("Quint fixture");
  for steps in [runs.constructions_test, runs.comparisons_test, runs.authority_test, runs.actor_path_uid_test] {
    let difference = first_difference(steps);
    assert!(difference.is_none(), "{difference:?}");
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LegacyUriLexer {
  host_with_final_dot_test: Vec<Step>,
  encoded_user_test: Vec<Step>,
}

#[test]
fn address_rejects_legacy_uri_lexer_observations() {
  let runs: LegacyUriLexer = from_str(include_str!("actor_address_legacy_uri_lexer_traces.json"))
    .expect("Quint fixtures with the old URI lexer rejections");
  for (steps, action, address) in [
    (
      runs.host_with_final_dot_test,
      r#"parseAddress("hostWithFinalDot")"#,
      Address::with_host_port("pekko", "sys", "host.example.", 2552),
    ),
    (
      runs.encoded_user_test,
      r#"parseAddress("encodedUser")"#,
      Address::with_host_port("pekko", "my_sys", "host", 2552),
    ),
  ] {
    let difference = first_difference(steps).expect("the URI must parse");
    assert_eq!(difference.action, action);
    let (Observation::Parsed(expected), Observation::Parsed(actual)) = (difference.expected, difference.actual) else {
      panic!("the mismatch must come from URI parsing");
    };
    assert!(expected.address.is_empty());
    assert_eq!(actual.address, vec![Parts::read(&address)]);
  }
}

#[derive(Deserialize)]
struct PortWithoutUser {
  #[serde(rename = "portWithoutUserTest")]
  steps: Vec<Step>,
}

#[test]
fn address_rejects_a_port_without_user_info() {
  let run: PortWithoutUser = from_str(include_str!("actor_address_port_without_user_traces.json"))
    .expect("Quint fixture with the malformed URI");
  let difference = first_difference(run.steps).expect("the first parse must reject a port without user information");
  assert_eq!(difference.action, r#"parseAddress("missingUser")"#);
  let (Observation::Parsed(expected), Observation::Parsed(actual)) = (difference.expected, difference.actual) else {
    panic!("the mismatch must come from URI parsing");
  };
  assert_eq!(expected.address, vec![Parts::read(&Address::new("pekko", "sys"))]);
  assert!(actual.address.is_empty());
}

#[derive(Deserialize)]
struct Utf8Order {
  #[serde(rename = "utf16BeforeBmpTest")]
  steps: Vec<Step>,
}

#[test]
fn address_rejects_utf8_order_for_supplementary_characters() {
  let run: Utf8Order = from_str(include_str!("actor_address_utf8_order_traces.json"))
    .expect("Quint fixture with the reversed Unicode order");
  let difference = first_difference(run.steps).expect("UTF-8 order reverses the two names");
  assert_eq!(difference.action, r#"compareAddresses("unicode")"#);
  let (Observation::Compared(expected), Observation::Compared(actual)) = (difference.expected, difference.actual)
  else {
    panic!("the mismatch must come from comparison");
  };
  assert_eq!((expected.order, actual.order), (1, -1));
}

#[derive(Deserialize)]
struct DiscardPathUidFragment {
  #[serde(rename = "nonNumericUidTest")]
  steps: Vec<Step>,
}

#[test]
fn address_rejects_discarded_path_uid_fragment_observations() {
  let run: DiscardPathUidFragment = from_str(include_str!("actor_address_discard_path_uid_fragment_traces.json"))
    .expect("Quint fixture with discarded path UID fragment");
  let difference =
    first_difference(run.steps).expect("non-numeric UID fragment must be rejected by ActorPath::from_string");
  assert_eq!(difference.action, r#"parseActorPath("nonNumericF")"#);
  let (Observation::ParsedPath(expected), Observation::ParsedPath(actual)) = (difference.expected, difference.actual)
  else {
    panic!("the mismatch must come from ActorPath parsing");
  };
  assert!(expected.valid);
  assert!(!actual.valid);
}
