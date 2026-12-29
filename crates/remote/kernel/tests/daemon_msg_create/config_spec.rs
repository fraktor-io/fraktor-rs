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

//! Ports the `Config` cases of `MiscMessageSerializerSpec.scala`: the section of a deployment crosses the
//! wire as the JSON of `ConfigRenderOptions.concise` (`MiscMessageSerializer.scala:177-179, 553-556`).

use std::time::Duration;

use fraktor_actor_domain::actor::DeploySetting::{Given, NotGiven};
use fraktor_actor_kernel::kernel::{
  actor::deploy::{
    Deploy, DeploymentSection, DeploymentValue, DeploymentValueError, NumberOfInstances,
    OptimalSizeExploringResizerSection, ResizerSection, RouterSelection,
  },
  message::Message,
  serialization::{SerializationError, SerializationErrorKind, SerializerId},
};
use fraktor_remote_kernel::kernel::{
  control::{ControlPayload, ProtoWriter},
  serialization::remote_deployment::{Config, DaemonMsgCreate, RemoteDeploymentAllowList},
};

use crate::{create_data, factories, path_data, Node, WireProps};

const ANY_ACTOR: &str = "sample.AnyActor";

const MISC: SerializerId = SerializerId::new(16);

fn node() -> Node {
  Node::new(factories(&[ANY_ACTOR]), RemoteDeploymentAllowList::disabled())
}

/// The `Config` that a deployment with `section` has on the wire.
fn write(node: &Node, section: &DeploymentSection) -> Result<String, SerializationError> {
  let deploy = Deploy { section: section.clone(), ..Deploy::default() };
  let props = node.factories.props(ANY_ACTOR, vec![]).expect("a registered class");
  let create = Message::new(DaemonMsgCreate::new(props, deploy, "foo", node.system.dead_letters()));
  let bytes = node.serialization.find_serializer_for(&create)?.to_binary(&create)?;
  let config = ControlPayload::Message(&bytes).nested(2).bytes(2).expect("fields").expect("a Config").to_vec();
  Ok(String::from_utf8(config).expect("text"))
}

/// Reads a deployment whose `Config` is `json`.
fn read(node: &Node, json: &str) -> Result<DeploymentSection, SerializationError> {
  let mut deploy = ProtoWriter::new();
  deploy.bytes::<1>(b"");
  deploy.bytes::<2>(json.as_bytes());
  deploy.varint::<8>(16);
  deploy.bytes::<9>(b"CF");
  let props = WireProps { class_name: ANY_ACTOR, ..WireProps::default() }.encode(&path_data(""));
  let supervisor = path_data("pekko://serializers@127.0.0.1:25520/deadLetters");
  node.read(&create_data(&props, &deploy.finish(), &supervisor)).map(|create| create.deploy().section.clone())
}

/// Equal sections may hold a key in different ways. A section that is read back holds the same fields and settings.
#[track_caller]
fn assert_reads_back(read: &DeploymentSection, written: &DeploymentSection) {
  assert_eq!(read, written);
  assert_eq!(format!("{read:?}"), format!("{written:?}"));
}

/// A `Config` has no schema on the wire (`MiscMessageSerializer.scala:177-179, 553-556`): one that an
/// application sends keeps its values, also under the names of deployment settings.
#[test]
fn daemon_msg_create_config_of_an_application_has_no_schema() {
  let node = node();
  for json in [
    r#"{"within":"forever"}"#,
    r#"{"within":"5 seconds"}"#,
    r#"{"dispatcher":{"name":"worker"}}"#,
    r#"{"mailbox":[1,null],"router":{"a.b":{}},"virtual-nodes-factor":"many"}"#,
    r#"{"nr-of-instances":1.5,"optimal-size-exploring-resizer":{"enabled":"OFF"},"resizer":false}"#,
    r#"{"pool-dispatcher":{"type":"Dispatcher"},"routees":7,"tail-chopping-router":{"interval":true}}"#,
  ] {
    let read = node.serialization.deserialize(json.as_bytes(), MISC, "CF").expect("a Config");
    let bound = node.serialization.find_serializer_for(&read).expect("a bound serializer");
    assert_eq!(String::from_utf8(bound.to_binary(&read).expect("the same Config")).expect("text"), json);
  }
}

#[test]
fn daemon_msg_create_config_has_every_key() {
  let node = node();
  let mut section = DeploymentSection {
    router: Given(RouterSelection::from_setting("round-robin-pool")),
    nr_of_instances: Given(NumberOfInstances::Value(-3)),
    within: Given(Duration::from_nanos(1_500_000_001)),
    virtual_nodes_factor: Given(10),
    dispatcher: Given(String::from("a \"quoted\" \u{1F600}\n name")),
    mailbox: Given(String::new()),
    resizer: Given(ResizerSection::default()),
    optimal_size_exploring_resizer: Given(OptimalSizeExploringResizerSection::default()),
    pool_dispatcher_given: true,
    routees_paths: Given(vec![String::from("/user/a"), String::from("/user/b")]),
    tail_chopping_interval: Given(Duration::from_millis(10)),
    ..DeploymentSection::empty()
  };
  section.settings.insert(String::from("custom.key"), "value".into());
  let written = write(&node, &section).expect("a section");
  assert_reads_back(&read(&node, &written).expect("the same section"), &section);
}

#[test]
fn daemon_msg_create_config_of_an_empty_section() {
  let node = node();
  assert_eq!(write(&node, &DeploymentSection::empty()).expect("a section"), "{}");
  for json in ["", "{}", " { } "] {
    assert_eq!(read(&node, json).expect("a section"), DeploymentSection::empty());
  }
}

/// What a Pekko node renders: numbers without quotes, durations as written.
#[test]
fn daemon_msg_create_config_of_a_pekko_node() {
  let node = node();
  let json = r#"{"a":1,"b":{"c":[true,null]},"nr-of-instances":5,"resizer":{"enabled":"on"},"within":"5 seconds"}"#;
  let section = read(&node, json).expect("a section");
  assert_eq!(section.nr_of_instances, Given(NumberOfInstances::Value(5)));
  assert_eq!(section.within, Given(Duration::from_secs(5)));
  assert_eq!(section.resizer.given().map(|resizer| resizer.enabled.clone()), Some(Given(true)));
  let list = DeploymentValue::List(vec![DeploymentValue::Boolean(true), DeploymentValue::Null]);
  let settings = [
    ("a", DeploymentValue::Number(String::from("1"))),
    ("b.c", list),
    ("resizer.enabled", "on".into()),
    ("within", "5 seconds".into()),
  ];
  assert_eq!(section.settings, settings.map(|(key, value)| (key.to_owned(), value)).into());
}

/// Pekko renders the root of the `Config` as it is (`MiscMessageSerializer.scala:177-179`), so a value that
/// this node does not know leaves it with the type it came with.
#[test]
fn daemon_msg_create_config_keeps_the_types_of_unknown_values() {
  let node = node();
  for json in [
    r#"{"custom":[true,null]}"#,
    r#"{"custom":"[true,null]"}"#,
    r#"{"custom":null}"#,
    r#"{"custom":"null"}"#,
    r#"{"custom":true,"other":"true"}"#,
    r#"{"custom":1,"other":"1"}"#,
    r#"{"custom":1.5,"other":-2000}"#,
    r#"{"custom":{}}"#,
    r#"{"custom":{"a":null,"b":{"c":[]}}}"#,
    r#"{"custom":[{"a.b":[1,"1",{}]},[]]}"#,
    r#"{"resizer":{"custom":[1],"enabled":true}}"#,
    r#"{"resizer":{}}"#,
    r#"{"routees":{}}"#,
    r#"{"routees":{"custom":null,"paths":["/user/a"]}}"#,
    r#"{"routees":{"paths":["/user/a"]}}"#,
    r#"{"tail-chopping-router":{}}"#,
  ] {
    let section = read(&node, json).expect("a section");
    assert_eq!(write(&node, &section).expect("the same Config"), json);
  }
}

/// `Deploy` keeps the `Config` that was read (`DaemonMsgCreateSerializer.scala:122-136, 176`), and that one is
/// written again (`:62-67`): what a field reads from a value changes nothing about the value.
#[test]
fn daemon_msg_create_config_keeps_known_values_as_written() {
  let node = node();
  for json in [
    r#"{"nr-of-instances":1.5}"#,
    r#"{"nr-of-instances":"5"}"#,
    r#"{"nr-of-instances":20,"virtual-nodes-factor":"10"}"#,
    r#"{"nr-of-instances":2147483648}"#,
    r#"{"nr-of-instances":true}"#,
    r#"{"tail-chopping-router":{"interval":10},"within":"5 seconds"}"#,
    r#"{"tail-chopping-router":{"interval":"1.5s"},"within":1000}"#,
    r#"{"dispatcher":7,"mailbox":false,"router":"round-robin-pool"}"#,
    r#"{"router":"org.apache.pekko.routing.RoundRobinPool"}"#,
    r#"{"routees":{"custom":1,"paths":["/user/a",1.5]}}"#,
    r#"{"resizer":{"backoff-rate":0.1,"enabled":"on","lower-bound":1.5,"messages-per-resize":"10"}}"#,
    r#"{"resizer":{"backoff-threshold":"0.3","pressure-threshold":1,"rampup-rate":"nan","upper-bound":9.9}}"#,
    r#"{"optimal-size-exploring-resizer":{"action-interval":"5s","chance-of-exploration":0.4,"enabled":"off"}}"#,
    r#"{"optimal-size-exploring-resizer":{"downsize-after-underutilized-for":"72h","optimization-range":16}}"#,
  ] {
    let section = read(&node, json).expect("a section");
    assert_eq!(write(&node, &section).expect("the same Config"), json);
    let layered = DeploymentSection::empty().with_fallback(section);
    assert_eq!(write(&node, &layered).expect("the same Config"), json, "over a fallback");
  }
}

/// The fields hold what the getters of `Config` answer, next to the values as written.
#[test]
fn daemon_msg_create_config_reads_fields_from_the_values_as_written() {
  let node = node();
  let json = r#"{"nr-of-instances":1.5,"resizer":{"enabled":"on","lower-bound":2},"within":"5 seconds"}"#;
  let mut section = read(&node, json).expect("a section");
  assert_eq!(section.nr_of_instances, Given(NumberOfInstances::Value(1)));
  assert_eq!(section.within, Given(Duration::from_secs(5)));
  let resizer = ResizerSection { enabled: Given(true), lower_bound: Given(2), ..ResizerSection::empty() };
  assert_eq!(section.resizer, Given(resizer));
  let written = [
    ("nr-of-instances", DeploymentValue::Number(String::from("1.5"))),
    ("resizer.enabled", "on".into()),
    ("within", "5 seconds".into()),
  ];
  assert_eq!(section.settings, written.map(|(key, value)| (key.to_owned(), value)).into());

  section.nr_of_instances = Given(NumberOfInstances::Value(3));
  let changed = r#"{"nr-of-instances":3,"resizer":{"enabled":"on","lower-bound":2},"within":"5 seconds"}"#;
  assert_eq!(write(&node, &section).expect("the changed Config"), changed);
}

/// A field that is set after reading counts, also when the value that was read is of another type: an object
/// for a field with one value, or `null` and one value for a field with an object.
#[test]
fn daemon_msg_create_config_takes_a_changed_field_over_a_value_of_another_type() {
  type Change = fn(&mut DeploymentSection);
  let node = node();
  let changes: [(&str, Change, &str); 9] = [
    (
      r#"{"custom":1,"dispatcher":{"name":"worker"}}"#,
      |section| section.dispatcher = Given(String::from("new-dispatcher")),
      r#"{"custom":1,"dispatcher":"new-dispatcher"}"#,
    ),
    (
      r#"{"dispatcher":null}"#,
      |section| section.dispatcher = Given(String::from("new-dispatcher")),
      r#"{"dispatcher":"new-dispatcher"}"#,
    ),
    (
      r#"{"nr-of-instances":{}}"#,
      |section| section.nr_of_instances = Given(NumberOfInstances::Value(3)),
      r#"{"nr-of-instances":3}"#,
    ),
    (
      r#"{"routees":{"custom":1,"paths":{"a":"/user/a"}}}"#,
      |section| section.routees_paths = Given(vec![String::from("/user/b")]),
      r#"{"routees":{"custom":1,"paths":["/user/b"]}}"#,
    ),
    (
      r#"{"resizer":null}"#,
      |section| section.resizer = Given(ResizerSection { lower_bound: Given(2), ..ResizerSection::empty() }),
      r#"{"resizer":{"lower-bound":2}}"#,
    ),
    (
      r#"{"resizer":{"custom":1,"lower-bound":{"a":1}}}"#,
      |section| section.resizer = Given(ResizerSection { lower_bound: Given(2), ..ResizerSection::empty() }),
      r#"{"resizer":{"custom":1,"lower-bound":2}}"#,
    ),
    (
      r#"{"optimal-size-exploring-resizer":"off"}"#,
      |section| section.optimal_size_exploring_resizer = Given(OptimalSizeExploringResizerSection::empty()),
      r#"{"optimal-size-exploring-resizer":{}}"#,
    ),
    (
      r#"{"tail-chopping-router":[1]}"#,
      |section| section.tail_chopping_interval = Given(Duration::from_nanos(5)),
      r#"{"tail-chopping-router":{"interval":"5ns"}}"#,
    ),
    (r#"{"pool-dispatcher":7}"#, |section| section.pool_dispatcher_given = true, r#"{"pool-dispatcher":{}}"#),
  ];
  for (json, change, changed) in changes {
    let mut section = read(&node, json).expect("a section");
    change(&mut section);
    let written = write(&node, &section).unwrap_or_else(|error| panic!("{json}: {error}"));
    assert_eq!(written, changed, "{json}");
  }
}

/// `Config.withFallback` takes the preferred value with its spelling, never the spelling of the other one.
#[test]
fn daemon_msg_create_config_of_the_preferred_section_keeps_its_spelling() {
  let node = node();
  let fraction = read(&node, r#"{"nr-of-instances":1.5}"#).expect("a section");
  for other in [r#"{"nr-of-instances":1}"#, r#"{"nr-of-instances":3}"#, r#"{"nr-of-instances":"boom"}"#] {
    let section = read(&node, other).expect("a section");
    let merged = section.clone().with_fallback(fraction.clone());
    assert_eq!(write(&node, &merged).expect("the preferred value"), other);
    let merged = fraction.clone().with_fallback(section);
    assert_eq!(write(&node, &merged).expect("the preferred value"), r#"{"nr-of-instances":1.5}"#);
  }
}

/// `Config.getBoolean` takes its names in lower case only: config 1.4.9 answers `OFF` with a `WrongType`.
#[test]
fn daemon_msg_create_config_takes_flags_in_lower_case_only() {
  let node = node();
  let flag = |text: &str| {
    let section = read(&node, &format!(r#"{{"resizer":{{"enabled":"{text}"}}}}"#)).expect("a section");
    section.resizer.given().map(|resizer| resizer.enabled.clone())
  };
  for (text, value) in [("true", true), ("yes", true), ("on", true), ("false", false), ("no", false), ("off", false)] {
    assert_eq!(flag(text), Some(Given(value)), "{text}");
  }
  for text in ["TRUE", "True", "YES", "ON", "FALSE", "No", "OFF", "Off"] {
    assert_eq!(flag(text), Some(NotGiven), "{text}");
  }
}

/// `DaemonMsgCreateSerializer.scala:122-136` reads no key of the `Config`: a value that no field can hold
/// fails nothing here and stays as it came.
#[test]
fn daemon_msg_create_config_keeps_known_keys_that_no_field_can_hold() {
  let node = node();
  for json in [
    r#"{"dispatcher":null}"#,
    r#"{"dispatcher":{"name":"worker"},"mailbox":[1],"nr-of-instances":null,"router":null}"#,
    r#"{"optimal-size-exploring-resizer":{"action-interval":"soon","enabled":null}}"#,
    r#"{"pool-dispatcher":7}"#,
    r#"{"pool-dispatcher":null}"#,
    r#"{"pool-dispatcher":{"type":"Dispatcher"}}"#,
    r#"{"resizer":null,"routees":null,"tail-chopping-router":null}"#,
    r#"{"resizer":{"enabled":"OFF","lower-bound":-1,"upper-bound":3000000000}}"#,
    r#"{"resizer":{"enabled":null}}"#,
    r#"{"routees":{"paths":null},"tail-chopping-router":{"interval":null}}"#,
    r#"{"routees":{"paths":["/user/a",null]},"virtual-nodes-factor":"many"}"#,
    r#"{"within":"forever"}"#,
  ] {
    let section = read(&node, json).unwrap_or_else(|error| panic!("{json}: {error}"));
    assert_eq!(write(&node, &section).expect("the same Config"), json);
  }
}

/// The rules of `Config.getInt` for a number (`Resizer.scala:101-109`): the fraction is cut off, and the rest
/// has to fit in 32 bits.
#[test]
fn daemon_msg_create_config_cuts_the_fraction_of_an_integer_off() {
  let node = node();
  for (number, value) in [
    ("1.5", Given(1)),
    ("\"1.5\"", Given(1)),
    ("2e1", Given(20)),
    ("0.9", Given(0)),
    ("-0.5", Given(0)),
    ("2147483647.5", Given(2_147_483_647)),
    ("2147483648", NotGiven),
    ("-1", NotGiven),
    ("\"NaN\"", NotGiven),
  ] {
    let json = format!(r#"{{"nr-of-instances":2.5,"resizer":{{"lower-bound":{number}}}}}"#);
    let section = read(&node, &json).expect("a section");
    assert_eq!(section.nr_of_instances, Given(NumberOfInstances::Value(2)));
    assert_eq!(section.resizer.given().map(|resizer| resizer.lower_bound.clone()), Some(value), "{number}");
  }
}

/// `Config.getDuration` takes a number as milliseconds, and a text as a number and its unit.
#[test]
fn daemon_msg_create_config_reads_the_exponent_of_a_duration() {
  let node = node();
  for (duration, millis) in [
    ("1000", 1000),
    ("1e3", 1000),
    ("1.5E3", 1500),
    ("\"1e3\"", 1000),
    ("\"1e3 ms\"", 1000),
    ("\"2e0s\"", 2000),
    ("\"1.5 seconds\"", 1500),
  ] {
    let section = read(&node, &format!(r#"{{"within":{duration}}}"#)).expect("a section");
    assert_eq!(section.within, Given(Duration::from_millis(millis)), "{duration}");
  }
  for duration in ["-1", "\"1 fortnight\"", "\"e3\"", "true", "1e300"] {
    let section = read(&node, &format!(r#"{{"within":{duration}}}"#)).expect("a section");
    assert_eq!(section.within, NotGiven, "{duration}");
  }
}

/// What one side writes the other side reads: the depth is limited on both.
#[test]
fn daemon_msg_create_config_is_as_deep_on_both_sides() {
  let node = node();
  let nested =
    |lists: usize| (1..lists).fold(DeploymentValue::List(vec![]), |inner, _| DeploymentValue::List(vec![inner]));
  for (path, deepest) in [("a", 32), ("a.b.c", 30)] {
    let section =
      |lists| DeploymentSection { settings: [(path.to_owned(), nested(lists))].into(), ..DeploymentSection::empty() };
    let written = write(&node, &section(deepest)).expect("the deepest Config");
    assert_eq!(read(&node, &written).expect("the same section"), section(deepest));
    let error = write(&node, &section(deepest + 1)).expect_err("a deeper Config");
    assert!(error.to_string().contains("nested deeper than [32]"), "{error}");
  }
}

/// `Config.entrySet` names a key by its path, in which a part that holds a dot stands in quotes.
#[test]
fn daemon_msg_create_config_keeps_a_key_that_holds_a_dot() {
  let node = node();
  let json = r#"{"":"5","a":{"b":"2","c.d":"3","q\"\\.x":"4"},"a.b":"1","resizer.enabled":"6","sp ace":"7"}"#;
  let section = read(&node, json).expect("a section");
  let settings = [
    (r#""""#, "5"),
    ("a.b", "2"),
    (r#"a."c.d""#, "3"),
    (r#"a."q\"\\.x""#, "4"),
    (r#""a.b""#, "1"),
    (r#""resizer.enabled""#, "6"),
    ("sp ace", "7"),
  ];
  assert_eq!(section.settings, settings.map(|(key, value)| (key.to_owned(), value.into())).into());
  assert_eq!(section.resizer.given(), None);
  assert_eq!(write(&node, &section).expect("the same Config"), json);
}

#[test]
fn daemon_msg_create_config_with_a_malformed_path_is_refused() {
  let node = node();
  for path in ["", ".a", "a.", "a..b", "\"a", "\"a\"b", "\"a\".", "\"\\x\""] {
    let mut section = DeploymentSection::empty();
    section.settings.insert(String::from(path), "1".into());
    let error = write(&node, &section).expect_err("a malformed path");
    assert!(error.to_string().contains(&format!("key [{path}]")), "{error}");
  }
}

#[test]
fn daemon_msg_create_config_with_a_number_that_is_none_is_refused() {
  let node = node();
  for number in ["", "-inf", "NaN", "1,\"b\":2", "true", "0x1"] {
    let mut section = DeploymentSection::empty();
    let value = DeploymentValue::List(vec![DeploymentValue::Number(String::from(number))]);
    section.settings.insert(String::from("a"), value);
    let error = write(&node, &section).expect_err("no number");
    assert!(error.to_string().contains(&format!("key [a]: [{number}] is no number")), "{error}");
  }
}

#[test]
fn daemon_msg_create_config_that_is_malformed_is_refused() {
  let node = node();
  let deep = format!("{}1{}", "{\"a\":".repeat(5000), "}".repeat(5000));
  for json in ["{", "[]", "1", "{\"a\":1", "{\"a\":}", "{\"a\" 1}", "{} {}", "\"\\u12", &deep] {
    let error = read(&node, json).expect_err("malformed");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
  }
}

#[test]
fn daemon_msg_create_config_with_a_value_and_an_object_under_one_key_is_refused() {
  let node = node();
  let mut section = DeploymentSection::empty();
  section.settings.insert(String::from("a"), "1".into());
  section.settings.insert(String::from("a.b"), "2".into());
  let error = write(&node, &section).expect_err("a value and an object under one key");
  assert!(error.to_string().contains("key [a]"), "{error}");
}

/// Reads `hocon` as a `Config` of an application, and writes it again.
fn rewrite(node: &Node, hocon: &str) -> Result<String, SerializationError> {
  let read = node.serialization.deserialize(hocon.as_bytes(), MISC, "CF")?;
  let bytes = node.serialization.find_serializer_for(&read)?.to_binary(&read)?;
  Ok(String::from_utf8(bytes).expect("text"))
}

/// `MiscMessageSerializer.scala:553-556` reads the bytes with the parser of HOCON.
#[test]
fn daemon_msg_create_config_is_read_as_hocon() {
  let node = node();
  for (hocon, json) in [
    ("a = 1", r#"{"a":1}"#),
    ("a = 1\nb { c = two }", r#"{"a":1,"b":{"c":"two"}}"#),
    ("# comment\na.b : yes // comment\n\"c.d\" = null,", r#"{"a":{"b":"yes"},"c.d":null}"#),
    ("within = 10 seconds\nlist = [1.50, on\n true]", r#"{"list":[1.5,"on",true],"within":"10 seconds"}"#),
    ("a { b = 1 }, a { c = 2 }, d = 1, d = 2", r#"{"a":{"b":1,"c":2},"d":2}"#),
    (r#"{"a":{"b":1},"a":{"c":2}}"#, r#"{"a":{"b":1,"c":2}}"#),
    ("a = \"\"\"x\ny\"\"\"", r#"{"a":"x\ny"}"#),
    ("a = 18446744073709551616", r#"{"a":"18446744073709551616"}"#),
    ("# nothing", "{}"),
    (" ", "{}"),
  ] {
    assert_eq!(rewrite(&node, hocon).unwrap_or_else(|error| panic!("{hocon}: {error}")), json, "{hocon}");
  }
  let section = read(&node, "nr-of-instances = 5\nresizer { enabled = on }\nwithin = 5 seconds").expect("a section");
  assert_eq!(section.nr_of_instances, Given(NumberOfInstances::Value(5)));
  assert_eq!(section.within, Given(Duration::from_secs(5)));
  assert_eq!(section.resizer.given().map(|resizer| resizer.enabled.clone()), Some(Given(true)));
}

/// `WireConfig.scala:61-82`: every form of `include` is an empty object, a required one as well.
#[test]
fn daemon_msg_create_config_resolves_an_include_to_nothing() {
  let node = node();
  let file = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
  for include in [
    format!("\"{file}\""),
    format!("file(\"{file}\")"),
    format!("url(\"file:{file}\")"),
    String::from("classpath(\"reference.conf\")"),
    format!("required(\"{file}\")"),
    format!("required(file(\"{file}\"))"),
  ] {
    let hocon = format!("include {include}\na = 1");
    assert_eq!(rewrite(&node, &hocon).expect("a Config"), r#"{"a":1}"#, "{include}");
  }
}

#[test]
fn daemon_msg_create_config_that_is_malformed_hocon_is_refused() {
  let node = node();
  let deep = format!("{}1{}", "a{b=[".repeat(5000), "]}".repeat(5000));
  let deep_path = format!("{}a=1", "a.".repeat(5000));
  for (hocon, reason) in [
    ("a = ", "expected HOCON value"),
    ("a", "object key"),
    ("a = [1", "']'"),
    ("a { b = 1", "'}'"),
    ("a = \"b", "unclosed"),
    ("a = {} 1", "a"),
    ("[1]", "object"),
    ("include foo", "quoted resource name"),
    ("include file(\"a\"", "')'"),
    ("include url(\"nowhere\")", "invalid URL"),
    ("a + b = 1", "object key"),
    ("a = [{b += 1}]", "list"),
    (&deep, "nest"),
    (&deep_path, ""),
  ] {
    let error = rewrite(&node, hocon).expect_err("malformed");
    assert_eq!(error.kind(), SerializationErrorKind::NotSerializable);
    let text = error.to_string();
    assert!(text.contains("Invalid Config: ") && text.contains(reason), "{reason}: {text}");
  }
}

/// `MiscMessageSerializer.scala:177-179` renders with `ConfigRenderOptions.concise`: a number is written as its
/// value, and an integer beyond 64 bits is a text. Observed on `com.typesafe:config:1.4.9`.
#[test]
fn daemon_msg_create_config_writes_numbers_as_their_values() {
  let node = node();
  for (hocon, json) in [
    ("a = 1.50", r#"{"a":1.5}"#),
    ("a = 1.0", r#"{"a":1}"#),
    ("a = 2e3", r#"{"a":2000}"#),
    ("a = 12345678.5", r#"{"a":1.23456785E7}"#),
    ("a = 0.0001", r#"{"a":1.0E-4}"#),
    ("a = 007", r#"{"a":7}"#),
    ("a = 1.", r#"{"a":1}"#),
    ("a = 1e400", r#"{"a":Infinity}"#),
    ("a = [-1e400, 1e-400]", r#"{"a":[-Infinity,0]}"#),
    ("a = \"1.50\", b = 1.50 x", r#"{"a":"1.50","b":"1.50 x"}"#),
  ] {
    assert_eq!(rewrite(&node, hocon).unwrap_or_else(|error| panic!("{hocon}: {error}")), json, "{hocon}");
  }
  let section = read(&node, "nr-of-instances = 007, virtual-nodes-factor = 3., custom = 1.50").expect("a section");
  assert_eq!(section.nr_of_instances, Given(NumberOfInstances::Value(7)));
  assert_eq!(section.virtual_nodes_factor, Given(3));
  assert_eq!(section.settings["custom"].as_text(), Ok(Some("1.50")), "`getString` gives the text as written");
  assert_eq!(section.settings["nr-of-instances"].as_text(), Ok(Some("007")));
}

/// A field that this side sets has the same form as a value that it read.
#[test]
fn daemon_msg_create_config_writes_the_doubles_of_fields_as_their_values() {
  let node = node();
  for (value, json) in [
    (2.0, "2"),
    (0.1, "0.1"),
    (1e21, "1.0E21"),
    (1e-5, "1.0E-5"),
    (f64::INFINITY, r#""Infinity""#),
    (f64::NEG_INFINITY, r#""-Infinity""#),
  ] {
    let resizer = ResizerSection { rampup_rate: Given(value), ..ResizerSection::empty() };
    let section = DeploymentSection { resizer: Given(resizer), ..DeploymentSection::empty() };
    let written = write(&node, &section).expect("a section");
    assert_eq!(written, format!(r#"{{"resizer":{{"rampup-rate":{json}}}}}"#));
    assert_reads_back(&read(&node, &written).expect("the same section"), &section);
  }
}

/// `MiscMessageSerializer.scala:553-556` does not resolve what it reads, and `:177-179` writes it unresolved again.
#[test]
fn daemon_msg_create_config_keeps_substitutions_unresolved() {
  let node = node();
  for (hocon, json) in [
    ("a = ${b}", "{\"a\":${b}}"),
    ("a = ${b}\nb = 1", "{\"a\":${b},\"b\":1}"),
    ("a = [x ${?b}]", "{\"a\":[\"x \"${?b}]}"),
    ("a += 1", "{\"a\":${?a}[1]}"),
    ("a = [1.50], a += 007", "{\"a\":[1.5],\"a\":${?a}[7]}"),
    ("a { b = 1, b = ${c}, d = 2 }", "{\"a\":{\"b\":1,\"b\":${c},\"d\":2}}"),
    ("a = ${b}, a = {c = 1}, a = {d = ${e}}", "{\"a\":${b},\"a\":{\"c\":1},\"a\":{\"d\":${e}}}"),
    (
      "within = ${b}, resizer = ${c}, resizer { enabled = on }",
      "{\"resizer\":${c},\"resizer\":{\"enabled\":\"on\"},\"within\":${b}}",
    ),
  ] {
    let written = rewrite(&node, hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(written, json, "{hocon}");
    assert_eq!(rewrite(&node, &written).expect("the same Config"), json);
    let section = read(&node, hocon).unwrap_or_else(|error| panic!("{hocon}: {error}"));
    assert_eq!(write(&node, &section).expect("the same Config"), json, "in a deployment");
  }
}

/// `Deployer.scala:112` layers the configurations. A field below a substitution, or an object above one, is
/// written as a layer of its own. Observed on `com.typesafe:config:1.4.9`.
#[test]
fn daemon_msg_create_config_writes_a_field_and_the_substitution_at_its_path() {
  let node = node();
  let resizer = ResizerSection { rampup_rate: Given(1e21), ..ResizerSection::empty() };
  let fields =
    DeploymentSection { within: Given(Duration::from_secs(5)), resizer: Given(resizer), ..DeploymentSection::empty() };
  let waits = read(&node, "within = ${b}, resizer = ${c}").expect("a section");
  for (layered, json) in [
    (
      waits.clone().with_fallback(fields.clone()),
      "{\"resizer\":{\"rampup-rate\":1.0E21},\"resizer\":${c},\"within\":\"5000000000ns\",\"within\":${b}}",
    ),
    (
      fields.with_fallback(waits),
      "{\"resizer\":${c},\"resizer\":{\"rampup-rate\":1.0E21},\"within\":\"5000000000ns\"}",
    ),
  ] {
    assert_eq!(write(&node, &layered).expect("a section"), json);
    assert_eq!(rewrite(&node, json).expect("the same Config"), json);
  }
}

/// `ConfigException.NotResolved` comes when the value is read. Its neighbours are read as ever.
#[test]
fn daemon_msg_create_config_refuses_to_read_an_unresolved_value() {
  let node = node();
  let section = read(&node, "a = ${b}, b = 1, c = [1], c += 2, within = ${b}").expect("a section");
  for path in ["a", "c", "within"] {
    assert_eq!(section.settings[path].as_text(), Err(DeploymentValueError::NotResolved), "{path}");
  }
  assert_eq!(section.settings["b"].as_text(), Ok(Some("1")));
  assert_eq!(section.within, NotGiven);
}

#[test]
fn daemon_msg_create_config_with_a_text_that_is_no_substitution_is_refused() {
  let node = node();
  for text in ["", "1", "b", "${b", "${b}, c = 1", "${b}\nx = 2", "{b = ${c}}", "[${b}]"] {
    let mut section = DeploymentSection::empty();
    section.settings.insert(String::from("a"), DeploymentValue::Substitution(String::from(text)));
    let error = write(&node, &section).expect_err(text);
    assert!(error.to_string().contains(&format!("key [a]: [{text}] is no substitution")), "{error}");
  }
  // What follows a comment is on its own line in a file, but not on the wire.
  let mut section = DeploymentSection::empty();
  section.settings.insert(String::from("a"), DeploymentValue::Substitution(String::from("${b} // c")));
  section.settings.insert(String::from("d"), DeploymentValue::Boolean(true));
  assert_eq!(write(&node, &section).expect("a section"), "{\"a\":${b},\"d\":true}");

  let deep = format!("${{b}}{}{}", "[".repeat(40), "]".repeat(40));
  section.settings.insert(String::from("a"), DeploymentValue::Substitution(deep.clone()));
  let error = write(&node, &section).expect_err("nested too deep");
  assert!(error.to_string().contains("nested deeper"), "{error}");
  assert!(read(&node, &format!("a = {deep}")).is_err(), "neither side takes what the other refuses");

  let merge = DeploymentValue::DelayedMerge(vec![DeploymentValue::Null, "x".into()]);
  let mut section = DeploymentSection::empty();
  section.settings.insert(String::from("a"), DeploymentValue::List(vec![merge]));
  let error = write(&node, &section).expect_err("a merge in a list");
  assert!(error.to_string().contains("key [a]: a list holds a merge"), "{error}");
}

/// `Config.equals` of config 1.4.9, which `MiscMessageSerializerSpec.scala:205` calls: a number counts by its value.
/// The answers are those of the published jar.
#[test]
fn daemon_msg_create_config_compares_numbers_by_value() {
  let node = node();
  let read = |hocon: &str| {
    let read = node.serialization.deserialize(hocon.as_bytes(), MISC, "CF").expect("a Config");
    read.downcast_ref::<Config>().expect("a Config").clone()
  };
  for (left, right, equal) in [
    ("a = 2.0", "a = 2", true),
    ("a = 1.50", "a = 1.5", true),
    ("a = 007", "a = 7", true),
    ("a = 0.0", "a = -0.0", true),
    ("a = [{b = 1.0}]", "a = [{b = 1}]", true),
    ("a = 9223372036854775808", "a = \"9223372036854775808\"", true),
    ("a = 9007199254740993", "a = 9007199254740992.0", false),
    ("a = 2", "a = \"2\"", false),
    ("a = true", "a = \"true\"", false),
    ("a = null", "a = \"null\"", false),
    ("a = null", "", false),
    ("a = {}", "", false),
  ] {
    assert_eq!(read(left) == read(right), equal, "{left} == {right}");
  }

  // One that cannot be written compares as it is.
  let malformed = |text: &str| Config::new([(String::from("a"), DeploymentValue::Number(String::from(text)))].into());
  assert_eq!(malformed("x"), malformed("x"));
  assert_ne!(malformed("x"), malformed("y"));
  assert_ne!(malformed("x"), malformed("1"));

  // The text of an expression with a substitution is compared as it is written to the wire.
  let waiting =
    |text: &str| Config::new([(String::from("a"), DeploymentValue::Substitution(String::from(text)))].into());
  assert_eq!(waiting("${?b}[2.0]"), waiting("${?b}[2]"));
  assert_ne!(waiting("${?b}[2]"), waiting("${?b}[\"2\"]"));
}

/// Two settings are equal exactly when they are written alike, so the two halves of the comparison of a `Config` agree.
#[test]
fn daemon_msg_create_config_writes_equal_numbers_alike() {
  let node = node();
  let spellings = [
    "0",
    "-0",
    "-0.0",
    "1e-400",
    "4.9e-324",
    "1",
    "1.",
    "1.0",
    "1.5",
    "1.50",
    "-1.5",
    "007",
    "7",
    "1e2",
    "100",
    "1E+3",
    "1000.0",
    "0.1",
    "0.10000000000000001",
    "9007199254740992",
    "9007199254740993",
    "9007199254740993.0",
    "9223372036854775806",
    "9223372036854775807",
    "9.223372036854775808e18",
    "9223372036854775808",
    "9223372036854775808.0",
    "-9223372036854775808",
    "-9223372036854775808.0",
    "-9.3e18",
    "1e19",
    "10000000000000000000.0",
    "1e400",
    "1e500",
    "-1e400",
  ];
  let sections = spellings.map(|spelling| DeploymentSection {
    settings: [(String::from("a"), DeploymentValue::Number(String::from(spelling)))].into(),
    ..DeploymentSection::empty()
  });
  let written = sections.clone().map(|section| write(&node, &section).expect("a section"));
  for (left, left_json) in sections.iter().zip(&written) {
    for (right, right_json) in sections.iter().zip(&written) {
      assert_eq!(left == right, left_json == right_json, "{left_json} and {right_json}");
    }
  }
}

/// The `Config` of a deployment that was read is compared by the values of its numbers too (`Deployer.scala:146-156`),
/// also under the keys that a section has fields for.
#[test]
fn daemon_msg_create_config_of_a_deployment_compares_numbers_by_value() {
  let node = node();
  for (left, right, equal) in [
    ("nr-of-instances = 2.0", "nr-of-instances = 2", true),
    ("nr-of-instances = 2.5", "nr-of-instances = 2", false),
    ("nr-of-instances = \"2\"", "nr-of-instances = 2", false),
    ("nr-of-instances = 3000000000.0", "nr-of-instances = 3000000000", true),
    ("nr-of-instances = \"3000000000\"", "nr-of-instances = 3000000000", false),
    ("resizer { rampup-rate = 0.20 }", "resizer.rampup-rate = 0.2", true),
    ("resizer.rampup-rate = NaN", "resizer.rampup-rate = NaN", true),
    ("resizer.rampup-rate = nan", "resizer.rampup-rate = NaN", false),
    ("custom = 1.50", "custom = 1.5", true),
    ("custom { list = [2.0] }", "custom.list = [2]", true),
    ("custom { list = [2.0] }", "custom.list = [\"2\"]", false),
    ("within = 5s", "within = 5000ms", false),
  ] {
    let [left_section, right_section] = [left, right].map(|hocon| read(&node, hocon).expect("a section"));
    assert_eq!(left_section == right_section, equal, "{left} == {right}");
  }
}
