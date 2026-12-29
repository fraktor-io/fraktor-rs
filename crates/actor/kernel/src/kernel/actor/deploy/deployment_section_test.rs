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

//! `Deploy.withFallback` layers two sections as `config.withFallback` does (`Deployer.scala:109-117`).

use alloc::{
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec,
};
use core::time::Duration;

use fraktor_actor_domain::actor::DeploySetting::{Given, NotGiven};
use fraktor_actor_port::executor::ExecutorSettings;

use super::{
  DeploymentSection, DeploymentValue, DeploymentValueError, NumberOfInstances, OptimalSizeExploringResizerSection,
  ResizerSection, RouterSelection,
};

fn settings(entries: &[(&str, DeploymentValue)]) -> BTreeMap<String, DeploymentValue> {
  entries.iter().map(|(path, value)| (path.to_string(), value.clone())).collect()
}

fn section(entries: &[(&str, DeploymentValue)]) -> DeploymentSection {
  DeploymentSection { settings: settings(entries), ..DeploymentSection::empty() }
}

/// Equal sections may hold a key in different ways, so the tests of a merge compare what the result holds: each field,
/// and each setting with its characters.
#[track_caller]
fn assert_held_alike(actual: &DeploymentSection, expected: &DeploymentSection) {
  assert_eq!(actual, expected);
  assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
}

#[test]
fn the_pool_mailbox_is_absent_only_for_a_missing_or_null_setting() {
  let key = "pool-dispatcher.mailbox";
  let other = section(&[("pool-dispatcher.mailbox-type", DeploymentValue::from("other"))]);
  assert_eq!(other.read_pool_dispatcher_mailbox(), Ok(None));
  for (value, name) in [
    (DeploymentValue::Null, None),
    (DeploymentValue::from("custom"), Some("custom")),
    (DeploymentValue::from(""), Some("")),
    (DeploymentValue::Boolean(true), Some("true")),
    (DeploymentValue::Number("12".into()), Some("12")),
  ] {
    assert_eq!(section(&[(key, value)]).read_pool_dispatcher_mailbox(), Ok(name.map(String::from)));
  }
}

/// Observed on Pekko 2.0.0 with config 1.4.9: each quoted spelling names the mailbox, and one quoted key that
/// holds the dot names another setting (`Dispatchers.scala:342-343`).
#[test]
fn the_pool_mailbox_is_found_by_the_keys_of_its_path() {
  let custom = || DeploymentValue::from("custom");
  let nested = DeploymentValue::Object(settings(&[("mailbox", custom())]));
  for (path, value) in [
    (r#""pool-dispatcher".mailbox"#, custom()),
    (r#""pool-dispatcher"."mailbox""#, custom()),
    (r#"pool-dispatcher."mailbox""#, custom()),
    (r#""pool-dispatcher""#, nested),
  ] {
    let given = section(&[(path, value)]);
    assert_eq!(given.read_pool_dispatcher_mailbox(), Ok(Some("custom".to_string())), "{path}");
    let merged = given.with_fallback(DeploymentSection::default());
    assert_eq!(merged.read_pool_dispatcher_mailbox(), Ok(Some("custom".to_string())), "{path} after a merge");
  }
  let other = section(&[(r#""pool-dispatcher.mailbox""#, custom())]);
  assert_eq!(other.read_pool_dispatcher_mailbox(), Ok(None));
}

/// A map can hold two spellings of one path. The read takes the value that a merge keeps.
#[test]
fn the_pool_mailbox_of_two_spellings_is_the_one_that_a_merge_keeps() {
  let both = section(&[("pool-dispatcher.mailbox", "plain".into()), (r#""pool-dispatcher".mailbox"#, "quoted".into())]);
  let read = both.read_pool_dispatcher_mailbox();
  assert_eq!(read, both.with_fallback(DeploymentSection::default()).read_pool_dispatcher_mailbox());
}

/// A key below a value that is no object is not the same as a key that is not written.
#[test]
fn a_setting_is_read_by_the_keys_of_its_path() {
  let host = || DeploymentValue::Object(settings(&[("host", "wallace".into())]));
  for (path, value) in [("remote", host()), ("remote.host", "wallace".into()), (r#""remote".host"#, "wallace".into())] {
    let given = section(&[(path, value)]);
    assert_eq!(given.setting(&["remote"]), Ok(Some(host())), "{path}");
    assert_eq!(given.setting(&["remote", "host"]), Ok(Some("wallace".into())), "{path}");
    for absent in [&["host"][..], &["remote", "port"], &[]] {
      assert_eq!(given.setting(absent), Ok(None), "{path}: {absent:?}");
    }
    assert_eq!(given.setting(&["remote", "host", "name"]), Err(DeploymentValueError::NotAnObject), "{path}");
  }
  for value in [DeploymentValue::Null, "text".into(), DeploymentValue::List(vec![host()])] {
    let error = section(&[("target", value)]).setting(&["target", "nodes"]).expect_err("no object is above the key");
    assert_eq!(error, DeploymentValueError::NotAnObject);
    assert_eq!(error.to_string(), "a key above the value holds a value that is no object");
  }
  let empty = section(&[("target", DeploymentValue::Object(BTreeMap::new()))]);
  assert_eq!(empty.setting(&["target", "nodes"]), Ok(None));
  assert_eq!(empty.setting(&["target"]), Ok(Some(DeploymentValue::Object(BTreeMap::new()))));
  let waiting = section(&[("target", DeploymentValue::Substitution("${b}".into()))]);
  assert_eq!(waiting.setting(&["target", "nodes"]), Err(DeploymentValueError::NotResolved));
}

#[test]
fn the_pool_mailbox_reports_an_unresolved_value_at_its_path() {
  let substitution = DeploymentValue::Substitution("${mailbox}".into());
  let merge = DeploymentValue::DelayedMerge(vec![DeploymentValue::from("fallback"), substitution.clone()]);
  for value in [substitution, merge] {
    let deployment = section(&[("pool-dispatcher.mailbox", value)]);
    let error = deployment.read_pool_dispatcher_mailbox().expect_err("the mailbox still needs resolution");
    assert_eq!(error.to_string(), "pool-dispatcher.mailbox: the value holds a substitution that is not resolved");
  }
}

#[test]
fn the_pool_mailbox_rejects_lists_and_objects_even_after_a_merge() {
  for key in ["pool-dispatcher.mailbox", r#""pool-dispatcher".mailbox"#] {
    for value in [
      DeploymentValue::List(vec![]),
      DeploymentValue::Object(BTreeMap::new()),
      DeploymentValue::Object(settings(&[("name", DeploymentValue::from("custom"))])),
    ] {
      let merged = section(&[(key, value)]).with_fallback(DeploymentSection::default());
      let error = merged.read_pool_dispatcher_mailbox().expect_err("a list or object is not a mailbox name");
      assert!(error.to_string().contains("pool-dispatcher.mailbox"), "{error}");
    }
  }
}

#[test]
fn with_fallback_layers_the_settings_by_the_keys_of_their_paths() {
  let (null, empty) = (DeploymentValue::Null, DeploymentValue::Object(BTreeMap::new()));
  let list = DeploymentValue::List(vec![]);
  let (x, y) = (DeploymentValue::from("x"), DeploymentValue::from("y"));
  let cases = [
    (vec![("a", null.clone())], vec![("a.b", x.clone())], vec![("a", null.clone())]),
    (vec![("a", y.clone())], vec![("a.b.c", x.clone()), ("ab", x.clone())], vec![("a", y.clone()), ("ab", x.clone())]),
    (vec![("a", list.clone())], vec![("a.b", x.clone())], vec![("a", list)]),
    (vec![("a.b", y.clone())], vec![("a", x.clone())], vec![("a.b", y.clone())]),
    (
      vec![("a.b", y.clone())],
      vec![("a.b", x.clone()), ("a.c", x.clone())],
      vec![("a.b", y.clone()), ("a.c", x.clone())],
    ),
    (vec![("a", empty.clone())], vec![("a.b", x.clone())], vec![("a.b", x.clone())]),
    (vec![("a", empty.clone())], vec![("a", x.clone())], vec![("a", empty.clone())]),
    (vec![("a.b", y.clone())], vec![("a", empty)], vec![("a.b", y.clone())]),
    // A dot inside quotes separates nothing.
    (vec![("\"a.b\"", null.clone())], vec![("a.b", x.clone())], vec![("\"a.b\"", null.clone()), ("a.b", x.clone())]),
    (vec![("\"a.b\"", null.clone())], vec![("\"a.b\".c", x.clone())], vec![("\"a.b\"", null.clone())]),
    // Different spellings of one key.
    (vec![("\"\\u0061\"", null.clone())], vec![("a.b", x.clone())], vec![("\"\\u0061\"", null)]),
    (vec![("\"\\ud83d\\ude00\"", y.clone())], vec![("\u{1F600}", x.clone())], vec![("\"\\ud83d\\ude00\"", y.clone())]),
    (vec![("a..b", y.clone())], vec![("a", x.clone())], vec![("a..b", y), ("a", x)]),
  ];
  for (preferred, fallback, layered) in cases {
    let result = section(&preferred).with_fallback(section(&fallback));
    assert_eq!(result.settings, settings(&layered), "{preferred:?} over {fallback:?}");
  }
}

/// `Config.withFallback` of config 1.4.9 delays the merge of a value that is not resolved.
#[test]
fn with_fallback_keeps_both_values_when_one_waits_for_a_substitution() {
  let b = || DeploymentValue::Substitution("${b}".to_string());
  let x = || DeploymentValue::from("x");
  let object = |key: &str| DeploymentValue::Object(settings(&[(key, x())]));
  let merge = DeploymentValue::DelayedMerge;
  let cases = [
    (vec![("a", b())], vec![("a", x())], vec![("a", merge(vec![x(), b()]))]),
    (vec![("a", b())], vec![("a.c", x()), ("d", x())], vec![("a", merge(vec![object("c"), b()])), ("d", x())]),
    (vec![("a.c", x())], vec![("a", b())], vec![("a", merge(vec![b(), object("c")]))]),
    (vec![("a", x())], vec![("a", b())], vec![("a", x())]),
    (vec![("a.b", x())], vec![("a.c", b())], vec![("a.b", x()), ("a.c", b())]),
    (vec![("a", merge(vec![b(), object("c")]))], vec![("a", b())], vec![("a", merge(vec![b(), b(), object("c")]))]),
    (vec![("a", merge(vec![x(), b()]))], vec![("a.c", x())], vec![("a", merge(vec![x(), b()]))]),
  ];
  for (preferred, fallback, layered) in cases {
    let result = section(&preferred).with_fallback(section(&fallback));
    assert_eq!(result.settings, settings(&layered), "{preferred:?} over {fallback:?}");
  }
}

#[test]
fn with_fallback_hides_a_field_behind_a_setting_at_its_path() {
  let filled = || DeploymentSection {
    nr_of_instances: Given(NumberOfInstances::Value(3)),
    dispatcher: Given("theirs".to_string()),
    resizer: Given(ResizerSection::default()),
    optimal_size_exploring_resizer: Given(OptimalSizeExploringResizerSection::default()),
    pool_dispatcher_given: true,
    routees_paths: Given(vec!["/user/a".to_string()]),
    ..DeploymentSection::empty()
  };
  let paths = ["dispatcher", "resizer", "optimal-size-exploring-resizer.enabled", "pool-dispatcher", "routees"];
  let preferred = section(&paths.map(|path| (path, DeploymentValue::Null)));
  let layered = preferred.clone().with_fallback(filled());
  assert_eq!(layered.settings, preferred.settings);
  assert_eq!(layered.nr_of_instances, Given(NumberOfInstances::Value(3)));
  assert_eq!((&layered.dispatcher, &layered.resizer, &layered.routees_paths), (&NotGiven, &NotGiven, &NotGiven));
  assert!(!layered.pool_dispatcher_given);
  let exploring = layered.optimal_size_exploring_resizer.given().expect("the other keys stay");
  assert_eq!((&exploring.enabled, &exploring.lower_bound), (&NotGiven, &Given(1)));

  let layered =
    section(&[("dispatcher.name", "mine".into()), ("resizer.custom", "mine".into())]).with_fallback(filled());
  assert_eq!(layered.dispatcher, NotGiven);
  assert_eq!(layered.resizer, Given(ResizerSection::default()));
}

#[test]
fn with_fallback_hides_a_setting_behind_a_field_at_its_path() {
  let preferred = DeploymentSection {
    dispatcher: Given("mine".to_string()),
    resizer: Given(ResizerSection { enabled: Given(true), ..ResizerSection::empty() }),
    ..DeploymentSection::empty()
  };
  let fallback = section(&[
    ("dispatcher.name", "theirs".into()),
    ("resizer.custom", "theirs".into()),
    ("resizer.enabled", "OFF".into()),
    ("within", "forever".into()),
  ]);
  let layered = preferred.clone().with_fallback(fallback);
  assert_eq!(layered.settings, settings(&[("resizer.custom", "theirs".into()), ("within", "forever".into())]));
  assert_eq!((&layered.dispatcher, &layered.resizer), (&preferred.dispatcher, &preferred.resizer));

  let layered = preferred.clone().with_fallback(section(&[("resizer", DeploymentValue::Null)]));
  assert_held_alike(&layered, &preferred);
}

/// A value as written goes with the field that was read from it.
#[test]
fn with_fallback_takes_a_field_and_its_value_as_written_from_one_section() {
  let number = |value| Given(NumberOfInstances::Value(value));
  let written = settings(&[("nr-of-instances", DeploymentValue::Number("1.5".to_string()))]);
  let fraction = DeploymentSection { nr_of_instances: number(1), settings: written, ..DeploymentSection::empty() };
  let plain = DeploymentSection { nr_of_instances: number(3), ..DeploymentSection::empty() };
  assert_held_alike(&plain.clone().with_fallback(fraction.clone()), &plain);
  assert_held_alike(&fraction.clone().with_fallback(plain), &fraction);
  assert_held_alike(&DeploymentSection::empty().with_fallback(fraction.clone()), &fraction);
}

/// Observed on config 1.4.9: `within = 5s` below `within = ${b}` renders as `"within":"5s","within":${b}`, and
/// `resizer { enabled = on }` over `resizer = ${b}` as `"resizer":${b},"resizer":{"enabled":"on"}`.
#[test]
fn with_fallback_keeps_a_field_and_the_substitution_at_its_path() {
  let b = || DeploymentValue::Substitution("${b}".to_string());
  let merge = DeploymentValue::DelayedMerge;
  let object = |entries: &[(&str, DeploymentValue)]| DeploymentValue::Object(settings(entries));
  let on = || DeploymentSection {
    resizer: Given(ResizerSection { enabled: Given(true), rampup_rate: Given(1e21), ..ResizerSection::empty() }),
    ..DeploymentSection::empty()
  };
  let on_value =
    || object(&[("enabled", DeploymentValue::Boolean(true)), ("rampup-rate", DeploymentValue::Number("1e21".into()))]);
  let within = || DeploymentSection { within: Given(Duration::from_secs(5)), ..DeploymentSection::empty() };
  let paths = || DeploymentSection { routees_paths: Given(vec!["/a".to_string()]), ..DeploymentSection::empty() };
  let paths_value = || object(&[("paths", DeploymentValue::List(vec!["/a".into()]))]);
  let pool = || DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() };
  let waits = |path| section(&[(path, b())]);
  let cases = [
    (waits("within"), within(), vec![("within", merge(vec!["5000000000ns".into(), b()]))]),
    (waits("resizer"), on(), vec![("resizer", merge(vec![on_value(), b()]))]),
    (on(), waits("resizer"), vec![("resizer", merge(vec![b(), on_value()]))]),
    (waits("routees"), paths(), vec![("routees", merge(vec![paths_value(), b()]))]),
    (paths(), waits("routees"), vec![("routees", merge(vec![b(), paths_value()]))]),
    (waits("pool-dispatcher"), pool(), vec![("pool-dispatcher", merge(vec![object(&[]), b()]))]),
    (pool(), waits("pool-dispatcher"), vec![("pool-dispatcher", merge(vec![b(), object(&[])]))]),
  ];
  for (preferred, fallback, layered) in cases {
    let result = preferred.clone().with_fallback(fallback.clone());
    assert_held_alike(&result, &section(&layered));
  }

  // Only the key that waits leaves the object, and a preferred value that is no object hides the substitution.
  let layered = waits("resizer.enabled").with_fallback(on());
  assert_eq!(layered.settings, settings(&[("resizer.enabled", merge(vec![DeploymentValue::Boolean(true), b()]))]));
  assert_eq!(layered.resizer, Given(ResizerSection { rampup_rate: Given(1e21), ..ResizerSection::empty() }));
  assert_held_alike(&within().with_fallback(waits("within")), &within());
  assert_held_alike(&on().with_fallback(waits("resizer.enabled")), &on());

  // The value as it was written stands for the field that was read from it.
  let written = DeploymentSection { settings: settings(&[("within", "5s".into())]), ..within() };
  let layered = waits("within").with_fallback(written);
  assert_held_alike(&layered, &section(&[("within", merge(vec!["5s".into(), b()]))]));
}

/// A field that was set after its section was read counts, and the value that it was read from does not.
#[test]
fn with_fallback_layers_a_changed_field_instead_of_the_value_it_was_read_from() {
  let b = || DeploymentValue::Substitution("${?missing}".to_string());
  let merge = DeploymentValue::DelayedMerge;
  let object = |entries: &[(&str, DeploymentValue)]| DeploymentValue::Object(settings(entries));
  let read = |path, value| section(&[(path, value)]);
  let within = |value| DeploymentSection { within: Given(Duration::from_secs(8)), ..read("within", value) };
  let eight = || DeploymentValue::from("8000000000ns");
  for stale in ["5s".into(), DeploymentValue::Null, object(&[("a", "x".into())])] {
    let layered = read("within", b()).with_fallback(within(stale));
    assert_held_alike(&layered, &read("within", merge(vec![eight(), b()])));
  }

  let number = |value, written: &str| DeploymentSection {
    nr_of_instances: Given(NumberOfInstances::Value(value)),
    ..read("nr-of-instances", DeploymentValue::Number(written.to_string()))
  };
  for (value, layer) in [(1, "1.5"), (3, "3")] {
    let layered = read("nr-of-instances", b()).with_fallback(number(value, "1.5"));
    assert_held_alike(&layered, &read("nr-of-instances", merge(vec![DeploymentValue::Number(layer.to_string()), b()])));
  }

  // The keys of an object, on either side of the substitution.
  let resizer = |path, value| DeploymentSection {
    resizer: Given(ResizerSection { enabled: Given(false), ..ResizerSection::empty() }),
    ..read(path, value)
  };
  let off = |value| object(&[("enabled", value)]);
  for (path, stale, kept) in [
    ("resizer.enabled", "on", DeploymentValue::Boolean(false)),
    ("resizer.enabled", "off", "off".into()),
    ("resizer", "off", DeploymentValue::Boolean(false)),
  ] {
    let changed = || resizer(path, stale.into());
    let layered = read("resizer", b()).with_fallback(changed());
    assert_held_alike(&layered, &read("resizer", merge(vec![off(kept.clone()), b()])));
    let layered = changed().with_fallback(read("resizer", b()));
    assert_held_alike(&layered, &read("resizer", merge(vec![b(), off(kept)])));
  }
}

/// The settings of an executor have no form as a setting, so they stay in their field, and nothing sends them.
#[test]
fn with_fallback_keeps_the_executor_beside_the_substitution_at_its_path() {
  let executor = ExecutorSettings { throughput: Some(7), ..ExecutorSettings::empty() };
  let typed = || DeploymentSection { pool_dispatcher: Given(executor), ..DeploymentSection::empty() };
  let waits = || section(&[("pool-dispatcher", DeploymentValue::Substitution("${b}".to_string()))]);
  for layered in [typed().with_fallback(waits()), waits().with_fallback(typed())] {
    assert_eq!(layered.pool_dispatcher.given().and_then(|settings| settings.throughput), Some(7));
    assert!(matches!(layered.settings["pool-dispatcher"], DeploymentValue::DelayedMerge(_)));
  }
}

/// An object is the same configuration whether it is one setting or its keys have paths of their own.
#[test]
fn with_fallback_merges_an_object_that_is_one_setting_by_its_keys() {
  let b = || DeploymentValue::Substitution("${b}".to_string());
  let object = |entries: &[(&str, DeploymentValue)]| DeploymentValue::Object(settings(entries));
  let stored = section(&[("a", object(&[("c", "x".into()), ("d.\"\n", object(&[("e", "y".into())]))]))]);
  let layered = stored.clone().with_fallback(section(&[("a", b())]));
  let (_, value) = stored.settings.first_key_value().expect("the object");
  assert_eq!(layered.settings, settings(&[("a", DeploymentValue::DelayedMerge(vec![b(), value.clone()]))]));

  let layered = stored.with_fallback(section(&[("a.c", "z".into()), ("a.f", "z".into())]));
  let flat = [("a.c", "x".into()), ("a.\"d.\\\"\\u000a\".e", "y".into()), ("a.f", "z".into())];
  assert_eq!(layered.settings, settings(&flat));
  assert_eq!(layered.with_fallback(section(&[("a", b())])).settings.len(), 1, "the paths are read again");
}

fn number(spelling: &str) -> DeploymentValue {
  DeploymentValue::Number(spelling.to_string())
}

/// `Deploy.equals` compares the `Config` of two deployments (`Deployer.scala:146-156`). The answers are those of
/// the published config 1.4.9 jar.
#[test]
fn sections_are_equal_when_their_numbers_have_the_same_value() {
  for (left, right, equal) in [
    ("1.50", "1.5", true),
    ("2.0", "2", true),
    ("007", "7", true),
    ("-007.50", "-7.5", true),
    ("1.", "1", true),
    ("-.5", "-0.5", true),
    ("1e2", "100", true),
    ("1E+3", "1000.0", true),
    ("1.5", "1.6", false),
    ("1", "2", false),
    // Zero has no sign.
    ("-0.0", "0", true),
    ("-0", "0.0", true),
    ("1e-400", "0", true),
    ("4.9e-324", "0", false),
    // Two spellings of one double, and two integers that no double tells apart.
    ("0.1", "0.10000000000000001", true),
    ("9007199254740993", "9007199254740992", false),
    ("9007199254740993", "9007199254740993.0", false),
    ("9007199254740992", "9007199254740993.0", true),
    // A double at the end of 64 bits is the last integer.
    ("9223372036854775807", "9.223372036854775808e18", true),
    ("9223372036854775806", "9.223372036854775808e18", false),
    ("9223372036854775807", "1e19", false),
    ("-9223372036854775808", "-9223372036854775808.0", true),
    ("-9223372036854775808", "-9.3e18", false),
    ("1e19", "10000000000000000000.0", true),
    ("1e19", "1e20", false),
    // An integer beyond 64 bits is a text.
    ("9223372036854775808", "9223372036854775807", false),
    ("9223372036854775808", "9223372036854775808.0", false),
    ("1e400", "1e500", true),
    ("1e400", "-1e400", false),
  ] {
    let compared = |wrap: &dyn Fn(DeploymentValue) -> DeploymentValue| {
      let (left, right) = (section(&[("custom", wrap(number(left)))]), section(&[("custom", wrap(number(right)))]));
      assert_eq!(left == right, right == left, "{left:?} and {right:?}");
      left == right
    };
    assert_eq!(compared(&|value| value), equal, "{left} == {right}");
    assert_eq!(compared(&|value| DeploymentValue::List(vec![value])), equal, "[{left}] == [{right}]");
    let nested = |value| DeploymentValue::List(vec![DeploymentValue::Object(settings(&[("b", value)]))]);
    assert_eq!(compared(&nested), equal, "[{{b: {left}}}] == [{{b: {right}}}]");
    let merge = |value| DeploymentValue::DelayedMerge(vec![value, DeploymentValue::Substitution("${b}".to_string())]);
    assert_eq!(compared(&merge), equal, "{left} == {right} below a substitution");
  }
}

/// The answers of the config 1.4.9 jar again. A spelling that a configuration reads as a text is that text.
#[test]
fn a_number_is_equal_to_no_value_of_another_type() {
  let list = |items: &[DeploymentValue]| DeploymentValue::List(items.to_vec());
  let object = |entries: &[(&str, DeploymentValue)]| DeploymentValue::Object(settings(entries));
  for (left, right, equal) in [
    (number("2"), "2".into(), false),
    (number("1e400"), "1e400".into(), false),
    (number("1"), DeploymentValue::Boolean(true), false),
    (number("0"), DeploymentValue::Null, false),
    (number("2"), list(&[number("2")]), false),
    (number("9223372036854775808"), "9223372036854775808".into(), true),
    (number(".5"), number("0.5"), false),
    (number("NaN"), number("NaN"), true),
    (number("inf"), number("infinity"), false),
    ("1.50".into(), "1.5".into(), false),
    (DeploymentValue::Boolean(true), "true".into(), false),
    (DeploymentValue::Null, "null".into(), false),
    (DeploymentValue::Null, DeploymentValue::Null, true),
    (list(&[number("1"), number("2")]), list(&[number("2"), number("1")]), false),
    (list(&[number("1")]), list(&[number("1"), number("1")]), false),
    (list(&[number("2")]), list(&["2".into()]), false),
    (list(&[]), object(&[]), false),
    (object(&[("b", number("1.0")), ("c", number("2"))]), object(&[("c", number("2.0")), ("b", number("1"))]), true),
    (object(&[("b", number("1"))]), object(&[("b", number("1")), ("c", number("2"))]), false),
    (object(&[("b", number("1"))]), object(&[("c", number("1"))]), false),
  ] {
    assert_eq!(left == right, equal, "{left:?} == {right:?}");
    assert_eq!(right == left, equal, "{right:?} == {left:?}");
    let (left, right) = (section(&[("custom", left)]), section(&[("custom", right)]));
    assert_eq!(left == right, equal, "{left:?} == {right:?}");
  }
}

/// A field and the value that it was read from are one key of the `Config`: `nr-of-instances = 2.0` is
/// `nr-of-instances = 2`, and neither `2.5` nor the text `"2"` is, although the field reads all of them as two.
#[test]
fn a_field_is_equal_to_the_same_number_as_it_was_written() {
  let b = || DeploymentValue::Substitution("${b}".to_string());
  let instances = |entries: &[(&str, DeploymentValue)]| DeploymentSection {
    nr_of_instances: Given(NumberOfInstances::Value(2)),
    ..section(entries)
  };
  let plain = instances(&[]);
  for (written, equal) in [(number("2.0"), true), (number("2"), true), (number("2.5"), false), ("2".into(), false)] {
    let read = instances(&[("nr-of-instances", written)]);
    assert_eq!(read == plain, equal, "{read:?}");
    assert_eq!(plain == read, equal, "{read:?}");
    assert_eq!(read, read.clone());
  }
  // The field was set after the section was read, so what was written does not count.
  assert_eq!(instances(&[("nr-of-instances", number("3"))]), plain);
  assert_eq!(instances(&[("nr-of-instances", b())]), plain);
  assert_ne!(section(&[("nr-of-instances", b())]), plain);
  assert_ne!(DeploymentSection::empty(), plain);

  let rate = |rate, entries: &[(&str, DeploymentValue)]| DeploymentSection {
    resizer: Given(ResizerSection { rampup_rate: Given(rate), ..ResizerSection::empty() }),
    ..section(entries)
  };
  assert_eq!(rate(0.2, &[("resizer.rampup-rate", number("0.20"))]), rate(0.2, &[]));
  assert_ne!(rate(0.2, &[("resizer.rampup-rate", "0.2".into())]), rate(0.2, &[]));
  assert_eq!(rate(0.2, &[("resizer.rampup-rate", "nan".into())]), rate(0.2, &[]));
  assert_ne!(rate(0.2, &[]), rate(0.25, &[]));
  // A configuration has the text `NaN`, which equals itself.
  assert_eq!(rate(f64::NAN, &[]), rate(f64::NAN, &[]));
}

#[test]
fn nan_fields_keep_the_spelling_of_their_settings() {
  let resizer = ResizerSection { rampup_rate: Given(f64::NAN), ..ResizerSection::empty() };
  let exploring = OptimalSizeExploringResizerSection {
    downsize_ratio: Given(f64::NAN),
    ..OptimalSizeExploringResizerSection::empty()
  };
  for (path, field) in [
    ("resizer.rampup-rate", DeploymentSection { resizer: Given(resizer), ..DeploymentSection::empty() }),
    (
      "optimal-size-exploring-resizer.downsize-ratio",
      DeploymentSection { optimal_size_exploring_resizer: Given(exploring), ..DeploymentSection::empty() },
    ),
  ] {
    let written = |text: &str| DeploymentSection { settings: settings(&[(path, text.into())]), ..field.clone() };
    assert_ne!(written("nan"), written("NaN"));
    assert_eq!(written("nan"), section(&[(path, "nan".into())]));
    assert_eq!(written("NaN"), field);
    assert_eq!(written("0.5"), field);
  }
}

/// `"foo".bar = 1` and `foo { bar = 1.0 }` are one configuration, and a quoted key that holds the dot is another.
#[test]
fn sections_are_equal_when_their_paths_name_the_same_keys() {
  let object = |entries: &[(&str, DeploymentValue)]| DeploymentValue::Object(settings(entries));
  let flat = section(&[("foo.bar", number("1"))]);
  assert_eq!(section(&[(r#""foo".bar"#, number("1.0"))]), flat);
  assert_eq!(section(&[("foo", object(&[("bar", number("1.0"))]))]), flat);
  assert_ne!(section(&[(r#""foo.bar""#, number("1"))]), flat);
  assert_ne!(section(&[("foo", object(&[]))]), DeploymentSection::empty());
  assert_ne!(section(&[("foo", object(&[]))]), flat);
}

/// The settings of an executor have no form as a setting, so the comparison looks at their field.
#[test]
fn sections_with_different_pool_dispatchers_are_different() {
  let given = DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() };
  let executor = ExecutorSettings { throughput: Some(7), ..ExecutorSettings::empty() };
  let typed = DeploymentSection { pool_dispatcher: Given(executor), ..DeploymentSection::empty() };
  assert_ne!(given, DeploymentSection::empty());
  assert_ne!(typed, DeploymentSection::empty());
  assert_ne!(typed, given);
  assert_eq!(typed, typed.clone());
}

/// Each field is a key of the configuration, so a section that gives one more field is another section.
#[test]
fn each_field_of_a_section_counts() {
  let resizer = |given| DeploymentSection { resizer: Given(given), ..DeploymentSection::empty() };
  let exploring =
    |given| DeploymentSection { optimal_size_exploring_resizer: Given(given), ..DeploymentSection::empty() };
  let (keys, more) = (ResizerSection::empty, OptimalSizeExploringResizerSection::empty);
  let (half, second) = (|| Given(0.5), || Given(Duration::from_secs(1)));
  let sections = [
    DeploymentSection::empty(),
    DeploymentSection { router: Given(RouterSelection::RoundRobinPool), ..DeploymentSection::empty() },
    DeploymentSection { nr_of_instances: Given(NumberOfInstances::Value(1)), ..DeploymentSection::empty() },
    DeploymentSection { within: second(), ..DeploymentSection::empty() },
    DeploymentSection { virtual_nodes_factor: Given(1), ..DeploymentSection::empty() },
    DeploymentSection { dispatcher: Given("a".to_string()), ..DeploymentSection::empty() },
    DeploymentSection { mailbox: Given("a".to_string()), ..DeploymentSection::empty() },
    DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() },
    DeploymentSection { routees_paths: Given(vec!["/a".to_string()]), ..DeploymentSection::empty() },
    DeploymentSection { tail_chopping_interval: second(), ..DeploymentSection::empty() },
    resizer(keys()),
    resizer(ResizerSection { enabled: Given(true), ..keys() }),
    resizer(ResizerSection { lower_bound: Given(1), ..keys() }),
    resizer(ResizerSection { upper_bound: Given(1), ..keys() }),
    resizer(ResizerSection { pressure_threshold: Given(1), ..keys() }),
    resizer(ResizerSection { rampup_rate: half(), ..keys() }),
    resizer(ResizerSection { backoff_threshold: half(), ..keys() }),
    resizer(ResizerSection { backoff_rate: half(), ..keys() }),
    resizer(ResizerSection { messages_per_resize: Given(1), ..keys() }),
    exploring(more()),
    exploring(OptimalSizeExploringResizerSection { enabled: Given(true), ..more() }),
    exploring(OptimalSizeExploringResizerSection { lower_bound: Given(1), ..more() }),
    exploring(OptimalSizeExploringResizerSection { upper_bound: Given(1), ..more() }),
    exploring(OptimalSizeExploringResizerSection { chance_of_ramping_down_when_full: half(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { action_interval: second(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { downsize_after_underutilized_for: second(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { optimization_range: Given(1), ..more() }),
    exploring(OptimalSizeExploringResizerSection { explore_step_size: half(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { chance_of_exploration: half(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { downsize_ratio: half(), ..more() }),
    exploring(OptimalSizeExploringResizerSection { weight_of_latest_metric: half(), ..more() }),
  ];
  for (at, left) in sections.iter().enumerate() {
    for (other, right) in sections.iter().enumerate() {
      assert_eq!(left == right, at == other, "{left:?} and {right:?}");
    }
  }
}
