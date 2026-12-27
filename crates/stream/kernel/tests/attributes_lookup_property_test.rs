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

//! Generated checks for most-specific and least-specific attribute lookup.

// Property test for #552: over generated nested attribute lists, `Attributes::get` and
// `Attributes::get_first` pick exactly the entries that the proven domain lookup
// (`AttributeLookup::resolve_most_specific` / `resolve_least_specific`) picks for every built-in
// attribute type. Not a port of an original case; fixed-seed generator.

extern crate fraktor_actor;

use std::{any::Any, ptr};

use fraktor_stream_kernel::kernel::{
  attributes::{
    AsyncBoundaryAttribute, Attribute, Attributes, CancellationStrategyAttribute, DispatcherAttribute,
    InputBufferAttribute, MaxFixedBufferSizeAttribute, NameAttribute, SubscriptionTimeoutAttribute,
    SubscriptionTimeoutMode, SupervisionStrategyAttribute, SyncProcessingLimitAttribute,
  },
  stage::CancellationStrategy,
  supervision::SupervisionDecider,
};
use fraktor_stream_kernel_domain::attributes::{AttributeEntry, AttributeKind, AttributeLookup};

const CASES: usize = 2_000;

struct SplitMix64(u64);

impl SplitMix64 {
  fn next_u64(&mut self) -> u64 {
    self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.0;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn below(&mut self, bound: u32) -> u32 {
    u32::try_from(self.next_u64() % u64::from(bound)).expect("below a u32 bound")
  }
}

#[derive(Debug)]
struct CustomAttr;

impl Attribute for CustomAttr {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// One random attribute: one of the nine built-in types or a user-defined one.
fn random_attribute(rng: &mut SplitMix64) -> Attributes {
  let tag = rng.below(1_000);
  match rng.below(10) {
    | 0 => Attributes::from_attribute(InputBufferAttribute::new(tag % 8 + 1, 16).expect("valid input buffer")),
    | 1 => Attributes::dispatcher(format!("dispatcher-{tag}")),
    | 2 => Attributes::async_boundary(),
    | 3 => Attributes::name(format!("name-{tag}")),
    | 4 => Attributes::supervision_strategy(SupervisionDecider::resuming()),
    | 5 => Attributes::cancellation_strategy(CancellationStrategy::FailStage),
    | 6 => Attributes::from_attribute(SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Warn, u64::from(tag))),
    | 7 => Attributes::from_attribute(MaxFixedBufferSizeAttribute::new(tag + 1)),
    | 8 => Attributes::from_attribute(SyncProcessingLimitAttribute::new(tag + 1)),
    | _ => Attributes::from_attribute(CustomAttr),
  }
}

/// A nested attribute list: graph scopes combined outer-to-inner with `and`, as materialization
/// stacks them, each scope holding a few random attributes.
fn random_nested_attributes(rng: &mut SplitMix64) -> Attributes {
  let mut stacked = Attributes::none();
  for _ in 0..rng.below(4) + 1 {
    let mut scope = Attributes::none();
    for _ in 0..rng.below(5) {
      scope = scope.and(&random_attribute(rng));
    }
    stacked = stacked.and(&scope);
  }
  stacked
}

fn entries(attributes: &Attributes) -> Vec<AttributeEntry> {
  attributes
    .attribute_list()
    .iter()
    .enumerate()
    .map(|(index, attr)| AttributeEntry::new(attr.attribute_kind(), u32::try_from(index).expect("small list")))
    .collect()
}

fn at<A: Attribute>(attributes: &Attributes, index: Option<u32>) -> Option<&A> {
  let index = usize::try_from(index?).expect("index fits usize");
  attributes.attribute_list()[index].as_any().downcast_ref::<A>()
}

fn same<A>(left: Option<&A>, right: Option<&A>) -> bool {
  match (left, right) {
    | (Some(left), Some(right)) => ptr::eq(left, right),
    | (None, None) => true,
    | _ => false,
  }
}

/// `get` / `get_first` against the domain lookup called directly, for one attribute type whose
/// instances report `kind`; returns the accessor that disagrees, if any.
fn disagreement<A: Attribute>(attributes: &Attributes, kind: AttributeKind) -> Option<(AttributeKind, &'static str)> {
  let entries = entries(attributes);
  let most = at::<A>(attributes, AttributeLookup::resolve_most_specific(&entries, kind));
  let least = at::<A>(attributes, AttributeLookup::resolve_least_specific(&entries, kind));
  if !same(attributes.get::<A>(), most) {
    return Some((kind, "get vs resolve_most_specific"));
  }
  if !same(attributes.get_first::<A>(), least) {
    return Some((kind, "get_first vs resolve_least_specific"));
  }
  None
}

#[test]
fn get_and_get_first_agree_with_the_domain_lookup_on_generated_nested_lists() {
  let mut rng = SplitMix64(0x0552_A77B);
  for case in 0..CASES {
    let attributes = random_nested_attributes(&mut rng);
    let findings = [
      disagreement::<InputBufferAttribute>(
        &attributes,
        InputBufferAttribute::new(1, 16).expect("valid").attribute_kind(),
      ),
      disagreement::<DispatcherAttribute>(&attributes, DispatcherAttribute::new("d").attribute_kind()),
      disagreement::<AsyncBoundaryAttribute>(&attributes, AsyncBoundaryAttribute.attribute_kind()),
      disagreement::<NameAttribute>(&attributes, NameAttribute::new("n").attribute_kind()),
      disagreement::<SupervisionStrategyAttribute>(
        &attributes,
        SupervisionStrategyAttribute::new(SupervisionDecider::stopping()).attribute_kind(),
      ),
      disagreement::<CancellationStrategyAttribute>(
        &attributes,
        CancellationStrategyAttribute::new(CancellationStrategy::CompleteStage).attribute_kind(),
      ),
      disagreement::<SubscriptionTimeoutAttribute>(
        &attributes,
        SubscriptionTimeoutAttribute::new(SubscriptionTimeoutMode::Cancel, 0).attribute_kind(),
      ),
      disagreement::<MaxFixedBufferSizeAttribute>(&attributes, MaxFixedBufferSizeAttribute::new(1).attribute_kind()),
      disagreement::<SyncProcessingLimitAttribute>(&attributes, SyncProcessingLimitAttribute::new(1).attribute_kind()),
    ];
    assert!(findings.iter().all(Option::is_none), "case {case}: {findings:?} in {attributes:?}");
  }
}
