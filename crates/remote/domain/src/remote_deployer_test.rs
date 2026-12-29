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

use super::{
  DeployParseVerdict, PathHead, RemoteNodeName, RemotePathStrip, RouterFallbackVerdict, RouterShape, SettingForm,
  SettingReading, TargetNodes,
};

const NODES: [TargetNodes; 3] = [TargetNodes::Empty, TargetNodes::Addresses, TargetNodes::Malformed];
const ROUTERS: [RouterShape; 3] = [RouterShape::NoRouter, RouterShape::Pool, RouterShape::Other];

#[test]
fn the_remote_key_decides_before_the_target_nodes() {
  for nodes in NODES {
    for router in ROUTERS {
      let verdict = |remote| DeployParseVerdict::of(remote, nodes, router);
      assert_eq!(verdict(RemoteNodeName::Address), DeployParseVerdict::UseRemoteScope);
      assert_eq!(verdict(RemoteNodeName::Unparseable), DeployParseVerdict::RefuseNodeName);
    }
  }
}

#[test]
fn target_nodes_are_read_for_every_router_and_wrap_pools_only() {
  let verdict = |nodes, router| DeployParseVerdict::of(RemoteNodeName::Blank, nodes, router);
  for router in ROUTERS {
    assert_eq!(verdict(TargetNodes::Malformed, router), DeployParseVerdict::RefuseTargetNodes);
    assert_eq!(verdict(TargetNodes::Empty, router), DeployParseVerdict::KeepLocal);
  }
  assert_eq!(verdict(TargetNodes::Addresses, RouterShape::Pool), DeployParseVerdict::WrapPool);
  assert_eq!(verdict(TargetNodes::Addresses, RouterShape::NoRouter), DeployParseVerdict::KeepLocal);
  assert_eq!(verdict(TargetNodes::Addresses, RouterShape::Other), DeployParseVerdict::KeepLocal);
}

#[test]
fn only_a_remote_pool_around_a_remote_pool_is_refused() {
  assert_eq!(RouterFallbackVerdict::of(true, true), RouterFallbackVerdict::RefuseNested);
  assert_eq!(RouterFallbackVerdict::of(true, false), RouterFallbackVerdict::LayerOverItsLocal);
  assert_eq!(RouterFallbackVerdict::of(false, false), RouterFallbackVerdict::LayerOverIt);
  assert_eq!(RouterFallbackVerdict::of(false, true), RouterFallbackVerdict::LayerOverIt);
}

#[test]
fn a_system_actor_has_a_deployment_only_without_a_hop() {
  assert_eq!(RemotePathStrip::of(PathHead::System, false), RemotePathStrip::LookUpBelow);
  assert_eq!(RemotePathStrip::of(PathHead::System, true), RemotePathStrip::NoDeployment);
  for is_below_hop in [false, true] {
    let step = |head| RemotePathStrip::of(head, is_below_hop);
    assert_eq!(step(PathHead::Remote), RemotePathStrip::DropHop);
    assert_eq!(step(PathHead::User), RemotePathStrip::LookUpBelow);
    assert_eq!(step(PathHead::Other), RemotePathStrip::NoDeployment);
    assert_eq!(step(PathHead::End), RemotePathStrip::NoDeployment);
  }
}

#[test]
fn only_a_key_that_is_not_written_takes_the_default() {
  use SettingReading::{Default, Refused, Written};
  for (form, text, list) in [
    (SettingForm::Missing, Default, Default),
    (SettingForm::BelowValue, Refused, Refused),
    (SettingForm::Null, Refused, Refused),
    (SettingForm::Scalar, Written, Refused),
    (SettingForm::List, Refused, Written),
    (SettingForm::IndexedObject, Refused, Written),
    (SettingForm::Object, Refused, Refused),
    (SettingForm::Unresolved, Refused, Refused),
  ] {
    assert_eq!((form.read_as_text(), form.read_as_list()), (text, list), "{form:?}");
  }
}
