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
  string::{String, ToString},
  vec,
};

use fraktor_actor_kernel_domain::actor::DeploySetting::{Given, NotGiven};

use super::{
  DeploymentSection, DeploymentValue, NumberOfInstances, OptimalSizeExploringResizerSection, ResizerSection,
};

fn settings(entries: &[(&str, DeploymentValue)]) -> BTreeMap<String, DeploymentValue> {
  entries.iter().map(|(path, value)| (path.to_string(), value.clone())).collect()
}

fn section(entries: &[(&str, DeploymentValue)]) -> DeploymentSection {
  DeploymentSection { settings: settings(entries), ..DeploymentSection::empty() }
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
  assert_eq!(layered, preferred);
}

/// A value as written goes with the field that was read from it.
#[test]
fn with_fallback_takes_a_field_and_its_value_as_written_from_one_section() {
  let number = |value| Given(NumberOfInstances::Value(value));
  let written = settings(&[("nr-of-instances", DeploymentValue::Number("1.5".to_string()))]);
  let fraction = DeploymentSection { nr_of_instances: number(1), settings: written, ..DeploymentSection::empty() };
  let plain = DeploymentSection { nr_of_instances: number(3), ..DeploymentSection::empty() };
  assert_eq!(plain.clone().with_fallback(fraction.clone()), plain);
  assert_eq!(fraction.clone().with_fallback(plain), fraction);
  assert_eq!(DeploymentSection::empty().with_fallback(fraction.clone()), fraction);
}
