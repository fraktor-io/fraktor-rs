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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/serialization/WireConfigSpec.scala`.
//!
//! In Pekko, only the serializers of remoting and of the cluster call `WireConfig.parseString`
//! (`MiscMessageSerializer.scala:555`, `ClusterMessageSerializer.scala:268,279`). Here the bytes take the same
//! way: `MiscMessageSerializer` reads them as the `Config` with the manifest `CF`.
//!
//! The last case (`WireConfigSpec.scala:79-85`) guards the premise of the others: without the includer,
//! the directives are no dead text. `ConfigFactory.parseString` of the original resolves all three.
//! `Config::parse_str` of `fraktor-config-kernel` refuses all three, because it has no includer to follow
//! them with. That this test resolves none of them, neither `file()` nor `url()` nor `classpath()`, is an
//! omission that the owner approved on 2026-12-31: the reader of files is in `fraktor-config`, which the
//! crate boundary keeps out of this crate (#3101), nothing fetches from a URL, and a Rust program has no
//! class path.

extern crate fraktor_remote_testkit;

use std::{collections::BTreeMap, env, fs, path::PathBuf, process};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, deploy::DeploymentValue},
  message::Message,
  serialization::SerializationExtension,
};
use fraktor_config_kernel::Config as Hocon;
use fraktor_remote_kernel::kernel::serialization::{remote_deployment::Config, MiscMessageSerializer};
use support::start_system;

mod support {
  mod serializing_system;

  pub(super) use serializing_system::start_system;
}

const CONFIG_MANIFEST: &str = "CF";

struct Wire {
  system: ActorSystem,
}

impl Wire {
  fn new() -> Self {
    Self { system: start_system() }
  }

  /// `WireConfig.parseString(hocon)`.
  fn parse(&self, hocon: &str) -> Config {
    let serialization = self.system.extension(&SerializationExtension).expect("the serialization extension");
    let read = serialization
      .deserialize(hocon.as_bytes(), MiscMessageSerializer::DEFAULT_ID, CONFIG_MANIFEST)
      .unwrap_or_else(|error| panic!("{hocon}: {error}"));
    read.downcast_ref::<Config>().expect("a Config").clone()
  }

  /// What a serializer writes for `config`.
  fn render(&self, config: Config) -> String {
    let serialization = self.system.extension(&SerializationExtension).expect("the serialization extension");
    let message = Message::new(config);
    let serializer = serialization.find_serializer_for(&message).expect("a bound serializer");
    String::from_utf8(serializer.to_binary(&message).expect("a rendered Config")).expect("text")
  }
}

impl Drop for Wire {
  fn drop(&mut self) {
    self.system.terminate();
  }
}

/// A file that the parser must not read when a message asks it to.
struct SecretFile(PathBuf);

impl SecretFile {
  fn new(case: &str) -> Self {
    let path = env::temp_dir().join(format!("wire-config-spec-{}-{case}.conf", process::id()));
    fs::write(&path, "secret = leaked").expect("a temporary file");
    Self(path)
  }

  /// The path with `/` between its parts, which every system takes and HOCON does not read as an escape.
  fn path(&self) -> String {
    self.0.to_str().expect("a path in UTF-8").replace('\\', "/")
  }

  fn url(&self) -> String {
    format!("file:///{}", self.path().trim_start_matches('/'))
  }
}

impl Drop for SecretFile {
  fn drop(&mut self) {
    fs::remove_file(&self.0).expect("the temporary file is still there");
  }
}

#[track_caller]
fn assert_only_a_is_one(config: &Config) {
  assert_eq!(config.root(), &BTreeMap::from([(String::from("a"), DeploymentValue::Number(String::from("1")))]));
}

// WireConfig: parse ordinary HOCON
#[test]
fn parse_ordinary_hocon() {
  let config = Wire::new().parse("a = 1\nb { c = two }");
  assert_eq!(config.root()["a"], DeploymentValue::Number(String::from("1")));
  let DeploymentValue::Object(b) = &config.root()["b"] else { panic!("b is an object: {config:?}") };
  assert_eq!(b["c"].as_text().expect("a text"), Some("two"));
}

// WireConfig: parse what a serializer writes
#[test]
fn parse_what_a_serializer_writes() {
  let wire = Wire::new();
  let roles = ["a", "b"].map(DeploymentValue::from).to_vec();
  let cluster = DeploymentValue::Object([(String::from("roles"), DeploymentValue::List(roles.clone()))].into());
  let pekko = DeploymentValue::Object([(String::from("cluster"), cluster)].into());
  let rendered = wire.render(Config::new([(String::from("pekko"), pekko)].into()));
  assert_eq!(rendered, r#"{"pekko":{"cluster":{"roles":["a","b"]}}}"#);

  let config = wire.parse(&rendered);
  let DeploymentValue::Object(pekko) = &config.root()["pekko"] else { panic!("pekko is an object: {config:?}") };
  let DeploymentValue::Object(cluster) = &pekko["cluster"] else { panic!("cluster is an object: {config:?}") };
  assert_eq!(cluster["roles"], DeploymentValue::List(roles));
}

// WireConfig: not read a file named by an include
#[test]
fn not_read_a_file_named_by_an_include() {
  let secret = SecretFile::new("file");
  assert_only_a_is_one(&Wire::new().parse(&format!("include file(\"{}\")\na = 1", secret.path())));
}

// WireConfig: not read a file named by a required include
#[test]
fn not_read_a_file_named_by_a_required_include() {
  let secret = SecretFile::new("required");
  assert_only_a_is_one(&Wire::new().parse(&format!("include required(file(\"{}\"))\na = 1", secret.path())));
}

// WireConfig: not fetch a URL named by an include
#[test]
fn not_fetch_a_url_named_by_an_include() {
  // A file: URL stands in for an outbound request, so the test needs no network.
  let secret = SecretFile::new("url");
  assert_only_a_is_one(&Wire::new().parse(&format!("include url(\"{}\")\na = 1", secret.url())));
}

// WireConfig: not read a resource named by a classpath include
#[test]
fn not_read_a_resource_named_by_a_classpath_include() {
  assert_only_a_is_one(&Wire::new().parse("include classpath(\"reference.conf\")\na = 1"));
}

// WireConfig: differ from the default parser, which does resolve all three
// (here the default parser refuses all three)
#[test]
fn differ_from_the_default_parser() {
  let secret = SecretFile::new("default");
  let includes_file = format!("include file(\"{}\")", secret.path());
  let includes_url = format!("include url(\"{}\")", secret.url());
  for hocon in [includes_file.as_str(), includes_url.as_str(), "include classpath(\"reference.conf\")"] {
    let refused = Hocon::parse_str(hocon).expect_err(hocon).to_string();
    assert!(refused.contains("an include statement cannot be followed without an includer"), "{hocon}: {refused}");
  }
}
