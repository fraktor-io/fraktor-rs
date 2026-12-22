// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{format, vec::Vec};
use core::{any::Any, ptr};

use fraktor_stream_kernel_domain::attributes::{AttributeEntry, AttributeKind, AttributeLookup};

use super::Attributes;
use crate::kernel::{
  attributes::{
    AsyncBoundaryAttribute, Attribute, CancellationStrategyAttribute, DispatcherAttribute, InputBufferAttribute,
    MaxFixedBufferSizeAttribute, NameAttribute, SubscriptionTimeoutAttribute, SubscriptionTimeoutMode,
    SupervisionStrategyAttribute, SyncProcessingLimitAttribute,
  },
  stage::CancellationStrategy,
  supervision::SupervisionDecider,
};

#[derive(Debug)]
struct CustomAttr(u32);

impl Attribute for CustomAttr {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// One instance of every built-in attribute type, tagged by `tag`.
fn builtin_layer(tag: u32) -> Attributes {
  Attributes::none()
    .and_attribute(InputBufferAttribute::new(tag + 1, 16).expect("valid input buffer"))
    .and_attribute(CustomAttr(tag))
    .and_attribute(DispatcherAttribute::new(format!("dispatcher-{tag}")))
    .and_attribute(AsyncBoundaryAttribute)
    .and_attribute(NameAttribute::new(format!("name-{tag}")))
    .and_attribute(SupervisionStrategyAttribute::new(SupervisionDecider::resuming()))
    .and_attribute(CancellationStrategyAttribute::new(CancellationStrategy::FailStage))
    .and_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Warn, u64::from(tag)))
    .and_attribute(MaxFixedBufferSizeAttribute::new(tag + 1))
    .and_attribute(SyncProcessingLimitAttribute::new(tag + 1))
}

fn entries(attributes: &Attributes) -> Vec<AttributeEntry> {
  attributes
    .attribute_list()
    .iter()
    .enumerate()
    .map(|(index, attr)| AttributeEntry::new(attr.attribute_kind(), u32::try_from(index).expect("small list")))
    .collect()
}

fn resolved<A: Attribute>(attributes: &Attributes, index: Option<u32>) -> Option<&A> {
  let index = usize::try_from(index?).expect("index fits usize");
  attributes.attribute_list()[index].as_any().downcast_ref::<A>()
}

/// `get` / `get_first` must return exactly the entries the proven domain lookup selects.
fn assert_get_follows_domain_lookup<A: Attribute>(attributes: &Attributes, kind: AttributeKind) {
  assert_eq!(A::kind(), kind, "static kind of {kind:?}");
  let entries = entries(attributes);
  let most = resolved::<A>(attributes, AttributeLookup::resolve_most_specific(&entries, kind));
  let least = resolved::<A>(attributes, AttributeLookup::resolve_least_specific(&entries, kind));
  assert!(most.is_some() && least.is_some(), "domain lookup must find {kind:?}");
  assert!(ptr::eq(attributes.get::<A>().expect("head-most"), most.expect("checked")), "{kind:?} get");
  assert!(ptr::eq(attributes.get_first::<A>().expect("tail-most"), least.expect("checked")), "{kind:?} get_first");
}

fn builtin_kinds() -> Vec<AttributeKind> {
  builtin_layer(0).attribute_list().iter().map(|attr| attr.attribute_kind()).collect()
}

#[test]
fn every_builtin_attribute_type_has_its_own_kind() {
  let kinds: Vec<AttributeKind> = builtin_kinds().into_iter().filter(|kind| *kind != AttributeKind::Custom).collect();
  for (index, kind) in kinds.iter().enumerate() {
    assert!(!kinds[index + 1..].contains(kind), "{kind:?} is shared by two built-in attribute types");
  }
  assert_eq!(kinds.len(), 9, "every built-in attribute type needs a kind other than Custom: {kinds:?}");
}

#[test]
fn get_and_get_first_follow_the_domain_lookup_for_every_builtin_kind() {
  let attributes = builtin_layer(1).and(&builtin_layer(2));
  assert_get_follows_domain_lookup::<InputBufferAttribute>(
    &attributes,
    InputBufferAttribute::new(1, 16).expect("valid").attribute_kind(),
  );
  assert_get_follows_domain_lookup::<DispatcherAttribute>(&attributes, DispatcherAttribute::new("d").attribute_kind());
  assert_get_follows_domain_lookup::<AsyncBoundaryAttribute>(&attributes, AsyncBoundaryAttribute.attribute_kind());
  assert_get_follows_domain_lookup::<NameAttribute>(&attributes, NameAttribute::new("n").attribute_kind());
  assert_get_follows_domain_lookup::<SupervisionStrategyAttribute>(
    &attributes,
    SupervisionStrategyAttribute::new(SupervisionDecider::stopping()).attribute_kind(),
  );
  assert_get_follows_domain_lookup::<CancellationStrategyAttribute>(
    &attributes,
    CancellationStrategyAttribute::new(CancellationStrategy::CompleteStage).attribute_kind(),
  );
  assert_get_follows_domain_lookup::<SubscriptionTimeoutAttribute>(
    &attributes,
    SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 0).attribute_kind(),
  );
  assert_get_follows_domain_lookup::<MaxFixedBufferSizeAttribute>(
    &attributes,
    MaxFixedBufferSizeAttribute::new(1).attribute_kind(),
  );
  assert_get_follows_domain_lookup::<SyncProcessingLimitAttribute>(
    &attributes,
    SyncProcessingLimitAttribute::new(1).attribute_kind(),
  );
}

#[test]
fn custom_attributes_keep_head_most_and_tail_most_selection() {
  let attributes = builtin_layer(1).and(&builtin_layer(2));

  assert_eq!(attributes.get::<CustomAttr>().map(|attr| attr.0), Some(2));
  assert_eq!(attributes.get_first::<CustomAttr>().map(|attr| attr.0), Some(1));
}

/// A user-defined attribute that reports a built-in kind (allowed by the trait, used for async
/// classification).
#[derive(Debug)]
struct AsyncMarker;

impl Attribute for AsyncMarker {
  fn as_any(&self) -> &dyn Any {
    self
  }

  fn attribute_kind(&self) -> AttributeKind {
    AttributeKind::Dispatcher
  }
}

#[test]
fn custom_attribute_reporting_a_builtin_kind_does_not_hide_the_builtin_attribute() {
  let marker_inside = Attributes::dispatcher("chosen").and_attribute(AsyncMarker);
  let marker_outside = Attributes::from_attribute(AsyncMarker).and(&Attributes::dispatcher("chosen"));

  assert!(marker_inside.is_async());
  assert_eq!(marker_inside.get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher), Some("chosen"));
  assert_eq!(marker_outside.get_first::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher), Some("chosen"));
}
