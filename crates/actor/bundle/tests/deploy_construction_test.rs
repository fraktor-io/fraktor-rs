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

//! A user of the facade builds and reads a deployment without naming the
//! crate that defines its settings (#1358): a given setting is written with
//! `.into()`, an unset one is the default, and the empty name is
//! `NoDispatcherGiven` and `NoMailboxGiven` (`Deployer.scala:29-30`).

use core::time::Duration;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::{
  deploy::{Deploy, DeploymentSection, LocalScope, ResizerSection, RouterSelection},
  Props,
};

#[test]
fn a_deployment_is_built_with_into_and_default() {
  let deploy = Deploy {
    path: String::from("/svc"),
    section: DeploymentSection {
      router: RouterSelection::RoundRobinPool.into(),
      within: Duration::from_secs(9).into(),
      ..DeploymentSection::empty()
    },
    scope: LocalScope.into(),
    dispatcher: "my-dispatcher".into(),
    ..Deploy::default()
  };

  let props = Props::empty().with_deploy(&deploy).expect("the routers layer");
  let layered = props.deploy();

  assert_eq!(layered.scope, LocalScope.into());
  assert_eq!(layered.dispatcher.given().map(String::as_str), Some("my-dispatcher"));
  assert_eq!(layered.mailbox.given(), None, "NoMailboxGiven");
  assert_eq!(layered.section.within.given(), Some(&Duration::from_secs(9)));
  assert_eq!(layered.section.nr_of_instances.given(), None, "a key the configuration does not hold");
  assert_eq!(props.dispatcher(), Some("my-dispatcher"));
}

#[test]
fn an_empty_name_is_unset_and_an_explicit_default_is_written() {
  let props = Props::empty()
    .with_dispatcher("props-dispatcher")
    .with_deploy(&Deploy {
      dispatcher: "".into(),
      section: DeploymentSection { within: Duration::from_secs(5).into(), ..DeploymentSection::empty() },
      ..Deploy::default()
    })
    .expect("the routers layer");

  assert_eq!(props.dispatcher(), Some("props-dispatcher"));
  assert_eq!(props.deploy().section.within.given(), Some(&Duration::from_secs(5)), "the default value, written");
}

#[test]
fn a_partial_resizer_object_is_written_key_by_key() {
  let resizer = |section: ResizerSection| Deploy {
    section: DeploymentSection { resizer: section.into(), ..DeploymentSection::empty() },
    ..Deploy::default()
  };
  let props = Props::empty()
    .with_deploy(&resizer(ResizerSection { upper_bound: 9.into(), ..ResizerSection::empty() }))
    .expect("the routers layer")
    .with_deploy(&resizer(ResizerSection { lower_bound: 2.into(), ..ResizerSection::empty() }))
    .expect("the routers layer");

  let section = props.deploy().section;
  let layered = section.resizer.given().expect("the resizer object is held");
  assert_eq!((layered.lower_bound.given(), layered.upper_bound.given()), (Some(&2), Some(&9)));
  assert_eq!(layered.rampup_rate.given(), None, "a key neither object holds");
}
