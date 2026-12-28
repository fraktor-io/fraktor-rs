// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/internal/adapter/PropsAdapterSpec.scala`.

use std::collections::BTreeSet;

use fraktor_actor_typed_kernel::{
  adapter::PropsAdapter,
  behavior::Behaviors,
  props::{ActorTags, MailboxSelector, Props},
};

// "PropsAdapter" should "default to org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox"
#[test]
fn props_adapter_defaults_to_typed_default_mailbox() {
  let props = Props::empty();
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.mailbox(), Some("pekko.actor.typed.default-mailbox"));

  let props2: Props = MailboxSelector::default_mailbox().into();
  let pa2 = PropsAdapter::props(Behaviors::empty::<()>(), &props2);
  assert_eq!(pa2.mailbox(), Some("pekko.actor.typed.default-mailbox"));
}

// "PropsAdapter" should "adapt dispatcher from config"
#[test]
fn props_adapter_adapts_dispatcher_from_config() {
  let props = Props::empty().with_dispatcher_from_config("some.path");
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.dispatcher(), Some("some.path"));
}

// "PropsAdapter" should "adapt dispatcher same as parent"
#[test]
fn props_adapter_adapts_dispatcher_same_as_parent() {
  let props = Props::empty().with_dispatcher_same_as_parent();
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.dispatcher(), Some(".."));
}

// "PropsAdapter" should "adapt mailbox from config"
#[test]
fn props_adapter_adapts_mailbox_from_config() {
  let props: Props = MailboxSelector::from_config("some.path").into();
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.mailbox(), Some("some.path"));
}

// "PropsAdapter" should "adapt bounded mailbox"
#[test]
fn props_adapter_adapts_bounded_mailbox() {
  let props: Props = MailboxSelector::bounded(24).into();
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.mailbox(), Some("bounded-capacity:24"));
}

// "PropsAdapter" should "adapt tags"
#[test]
fn props_adapter_adapts_tags() {
  let props: Props = ActorTags::create("my-tag").into();
  let pa = PropsAdapter::props(Behaviors::empty::<()>(), &props);
  assert_eq!(pa.deploy().tags, BTreeSet::from([String::from("my-tag")]));
}

#[test]
fn tags_alone_are_enumerated() {
  let props = Props::from(ActorTags::create("a"));
  assert_eq!(props.len(), 1);
  assert_eq!(props.entries().len(), props.len());
}

#[test]
fn tags_preserve_mixed_order_and_filtering() {
  let tagged = Props::from(ActorTags::create("a"));
  let mailbox = Props::empty().with_mailbox_from_config("box");
  let mixed = tagged.clone().with_mailbox_from_config("box");
  assert_ne!(mixed, mailbox.clone().with_tags(ActorTags::create("a")));
  let chain = mixed.clone().with_dispatcher_default().with_tags(ActorTags::create("b"));
  assert_eq!(chain.entries().len(), 4);
  assert_eq!(&chain.entries()[2..], mixed.entries());
  assert_eq!(chain.all_tags(), vec![ActorTags::create("b"), ActorTags::create("a")]);
  assert_eq!(chain.without_tags(), mailbox.with_dispatcher_default());
  assert_eq!(chain.without_dispatchers(), mixed.with_tags(ActorTags::create("b")));
  assert_eq!(chain.without_mailboxes(), tagged.with_dispatcher_default().with_tags(ActorTags::create("b")));
}

#[test]
fn empty_head_tags_shadow_older_tags() {
  let props = Props::from(ActorTags::create("old")).with_tags(ActorTags::new(BTreeSet::new()));
  assert!(props.first_tags().unwrap().is_empty());
  assert!(PropsAdapter::props(Behaviors::empty::<()>(), &props).deploy().tags.is_empty());
}
