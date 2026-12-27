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

//! Ports `remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowJavaSerializationSpec.scala`,
//! and the `DaemonMsgCreate` case of `MessageContainerSerializerSpec.scala:50-55`.
//!
//! Left out are the closures that only Java serialization carries (lines 98-112).

use std::{collections::BTreeSet, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    deploy::{
      Deploy, DeployedRouter, DeploymentSection, DeploymentValue, GroupKind, LocalScope, NumberOfInstances,
      RouterSelection, Scope,
    },
    Props,
  },
  message::Message,
  routing::router_config::{FromConfig, GroupRouterConfig, PoolKind, RouterConfig},
  serialization::{NullSerializer, SerializationErrorKind},
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::{Address, DeploySetting};
use fraktor_remote_kernel::kernel::{
  remote_deployer::RemoteScope,
  serialization::remote_deployment::{
    ActorFactoryRegistry, Config, DaemonMsgCreate, RemoteDeploymentAllowList, RemoteProps,
  },
};

use crate::{EmptyActor, MarkerArg, Node};

const MY_ACTOR: &str =
  "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowJavaSerializationSpec$MyActor";
const MY_ACTOR_WITH_PARAM: &str =
  "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowJavaSerializationSpec$MyActorWithParam";
const ACTOR_WITH_PARAMETERS: &str =
  "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializerAllowJavaSerializationSpec$ActorWithDummyParameter";

fn node() -> Node {
  let mut factories = ActorFactoryRegistry::new();
  let mut register = |class_name: &str, takes: fn(&[Message]) -> bool| {
    let factory = move |args: &[Message]| takes(args).then(|| Props::new(|| EmptyActor));
    factories.register(class_name, factory).expect("a free name");
  };
  register(MY_ACTOR, <[Message]>::is_empty);
  register(
    MY_ACTOR_WITH_PARAM,
    |args| matches!(args, [ignore] if ignore.is::<String>() || NullSerializer::is_null_message(ignore)),
  );
  register(
    ACTOR_WITH_PARAMETERS,
    |args| matches!(args, [marker, text, actor] if marker.is::<MarkerArg>() && text.is::<String>() && actor.is::<ActorRef>()),
  );
  Node::new(factories, RemoteDeploymentAllowList::disabled())
}

fn props(node: &Node, class_name: &str, args: Vec<Message>) -> RemoteProps {
  node.factories.props(class_name, args).expect("a registered class")
}

/// Lines 63-79, without the arguments.
fn verify(node: &mut Node, props: RemoteProps, deploy: Deploy) -> DaemonMsgCreate {
  let sent = DaemonMsgCreate::new(props, deploy, "foo", node.supervisor());
  let read = node.round_trip(&sent);
  assert_eq!(read.props().class_name(), sent.props().class_name());
  assert_eq!(read.props().args().len(), sent.props().args().len());
  assert_eq!(read.props().props().deploy(), sent.props().props().deploy());
  assert_eq!(read.deploy(), sent.deploy());
  assert_eq!((read.path(), read.supervisor()), (sent.path(), sent.supervisor()));
  read
}

fn remote(host: &str, port: u16) -> DeploySetting<Arc<dyn Scope>> {
  RemoteScope { node: Address::with_host_port("pekko", "Test", host, port) }.into()
}

fn section(a: &str) -> DeploymentSection {
  let mut section = DeploymentSection::empty();
  section.settings.insert(String::from("a"), a.into());
  section
}

/// Lines 151-155.
#[test]
fn daemon_msg_create_without_arguments() {
  let mut node = node();
  let props = props(&node, MY_ACTOR, vec![]);
  verify(&mut node, props, Deploy::default());
}

/// Lines 157-165.
#[test]
fn daemon_msg_create_with_a_null_argument() {
  let mut node = node();
  let props = props(&node, MY_ACTOR_WITH_PARAM, vec![NullSerializer::null_message()]);
  let read = verify(&mut node, props, Deploy::default());
  assert!(NullSerializer::is_null_message(&read.props().args()[0]));
}

/// Lines 114-138 and 167-187.
#[test]
fn daemon_msg_create_with_deploy_and_router() {
  let round_robin = DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::RoundRobin, 5));
  for router in [round_robin, DeployedRouter::NoRouter] {
    let mut node = node();
    let first = Deploy {
      path: String::from("path1"),
      section: section("1"),
      router,
      scope: remote("host1", 1921),
      dispatcher: DeploySetting::Given(String::from("mydispatcher")),
      ..Deploy::default()
    };
    let second = Deploy {
      path: String::from("path2"),
      section: section("2"),
      router: DeployedRouter::FromConfig(FromConfig::default()),
      scope: remote("host2", 1922),
      ..Deploy::default()
    };
    let props = props(&node, MY_ACTOR, vec![]).with_deploy(&first).expect("the routers layer");
    let read = verify(&mut node, props, second);
    assert_eq!(read.props().props().dispatcher(), Some("mydispatcher"));
  }
}

/// Lines 189-198: one argument whose serializer has a manifest, and one whose serializer has none.
#[test]
fn daemon_msg_create_mixes_serializers_with_and_without_manifests() {
  let mut node = node();
  let (marker, dead_letters) = (MarkerArg(String::from("dummy")), node.system.dead_letters());
  let args = vec![Message::new(marker.clone()), Message::new(String::from("text")), Message::new(dead_letters.clone())];
  let props = props(&node, ACTOR_WITH_PARAMETERS, args);
  let read = verify(&mut node, props, Deploy::default());
  let [first, second, third] = read.props().args() else { panic!("three arguments expected") };
  assert_eq!(first.downcast_ref::<MarkerArg>(), Some(&marker));
  assert_eq!(second.downcast_ref::<String>().map(String::as_str), Some("text"));
  assert_eq!(third.downcast_ref::<ActorRef>(), Some(&dead_letters));
}

/// A `Config` that the actor takes reaches its factory with the values that it was sent with, also where
/// they are no settings of a deployment (`MiscMessageSerializer.scala:553-556`).
#[test]
fn daemon_msg_create_with_a_config_as_an_argument() {
  let mut factories = ActorFactoryRegistry::new();
  let factory = |args: &[Message]| matches!(args, [config] if config.is::<Config>()).then(|| Props::new(|| EmptyActor));
  factories.register(MY_ACTOR, factory).expect("a free name");
  let node = Node::new(factories, RemoteDeploymentAllowList::disabled());
  let worker = DeploymentValue::Object([(String::from("name"), "worker".into())].into());
  for (key, value) in [("within", "forever".into()), ("dispatcher", worker)] {
    let config = Config::new([(String::from(key), value)].into());
    let props = props(&node, MY_ACTOR, vec![Message::new(config.clone())]);
    let sent = DaemonMsgCreate::new(props, Deploy::default(), "foo", node.system.dead_letters());
    let read = node.round_trip(&sent);
    assert_eq!(read.props().args()[0].downcast_ref::<Config>(), Some(&config));
  }
}

/// `MessageContainerSerializerSpec.scala:50-55`.
#[test]
fn daemon_msg_create_with_a_tagged_actor() {
  let node = node();
  let tags: BTreeSet<String> = ["one", "two"].map(String::from).into();
  let deploy = Deploy::default().with_tags(tags.clone());
  let props = props(&node, MY_ACTOR, vec![]).with_tags(tags.clone());
  let read = node.round_trip(&DaemonMsgCreate::new(props, deploy, "/user/some/path", node.system.dead_letters()));
  assert_eq!((read.deploy().tags.clone(), read.props().props().tags().clone()), (tags.clone(), tags));
  assert_eq!((read.path(), read.supervisor()), ("/user/some/path", &node.system.dead_letters()));
}

/// `Props(deploy, actorClass, args)` has the deployment of the message and nothing else
/// (`DaemonMsgCreateSerializer.scala:222`), so what the factory of the receiver deploys with is dropped.
#[test]
fn daemon_msg_create_replaces_the_deployment_of_the_factory() {
  let sender = node();
  let mut factories = ActorFactoryRegistry::new();
  let factory = |_: &[Message]| {
    let deploy = Deploy {
      path: String::from("receiver"),
      section: section("receiver"),
      scope: LocalScope.into(),
      ..Deploy::default()
    };
    let props = Props::new(|| EmptyActor)
      .with_deploy(&deploy)
      .expect("the routers layer")
      .with_router(RouterConfig::new(PoolKind::RoundRobin, 5))
      .with_dispatcher("receiver-dispatcher")
      .with_mailbox("receiver-mailbox")
      .with_tags(["receiver"].map(String::from).into());
    Some(props)
  };
  factories.register(MY_ACTOR, factory).expect("a free name");
  let receiver = Node::new(factories, RemoteDeploymentAllowList::disabled());
  let mut other = DeploymentSection::empty();
  other.dispatcher = DeploySetting::Given(String::from("configured"));
  let routed = Deploy {
    path: String::from("sender"),
    section: other,
    router: DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::Random, 2)),
    dispatcher: DeploySetting::Given(String::from("sender-dispatcher")),
    ..Deploy::default()
  };
  for deploy in [Deploy::default(), routed] {
    let props = props(&sender, MY_ACTOR, vec![]).with_deploy(&deploy).expect("the routers layer");
    let sent = DaemonMsgCreate::new(props, Deploy::default(), "foo", receiver.system.dead_letters());
    let read = receiver.round_trip(&sent);
    assert_eq!(read.props().props().deploy(), sent.props().props().deploy());
  }
}

/// The pool that a section names crosses the wire as the pool that code builds.
#[test]
fn daemon_msg_create_with_the_pool_of_a_section() {
  let node = node();
  let section = DeploymentSection {
    router: DeploySetting::Given(RouterSelection::from_setting("random-pool")),
    nr_of_instances: DeploySetting::Given(NumberOfInstances::Value(3)),
    within: DeploySetting::Given(Duration::from_millis(1500)),
    ..DeploymentSection::empty()
  };
  let router =
    DeployedRouter::Pool { kind: PoolKind::Random, nr_of_instances: 3, resizer: None, use_pool_dispatcher: false };
  let deploy = Deploy { section, router, ..Deploy::default() };
  let supervisor = node.system.dead_letters();
  let read = node.round_trip(&DaemonMsgCreate::new(props(&node, MY_ACTOR, vec![]), deploy.clone(), "foo", supervisor));
  assert_eq!(read.deploy().section, deploy.section);
  assert!(
    matches!(&read.deploy().router, DeployedRouter::PoolConfig(pool) if *pool == RouterConfig::new(PoolKind::Random, 3))
  );
}

/// Pekko binds no serializer to a group, nor to `SmallestMailboxPool`, which is a [`RouterConfig`] here.
#[test]
fn daemon_msg_create_with_a_router_without_a_serializer_is_not_written() {
  let node = node();
  let not_serializable = SerializationErrorKind::NotSerializable;
  for (router, kind) in [
    (DeployedRouter::Group { kind: GroupKind::RoundRobin, paths: vec![] }, not_serializable),
    (DeployedRouter::GroupConfig(GroupRouterConfig::new(GroupKind::RoundRobin, vec![])), not_serializable),
    (
      DeployedRouter::PoolConfig(RouterConfig::new(PoolKind::SmallestMailbox, 2)),
      SerializationErrorKind::IllegalArgument,
    ),
  ] {
    let deploy = Deploy { router, ..Deploy::default() };
    let create = DaemonMsgCreate::new(props(&node, MY_ACTOR, vec![]), deploy, "foo", node.system.dead_letters());
    let message = Message::new(create);
    let bound = node.serialization.find_serializer_for(&message).expect("a bound serializer");
    let error = bound.to_binary(&message).expect_err("the router has no serializer");
    assert_eq!(error.kind(), kind, "{error}");
  }
}
