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

//! Stream attributes (`Attributes.scala`, `StreamSubscriptionTimeout.scala`).
//!
//! Ordered, immutable stream attribute collection (`Attributes.scala:54-383`).

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};
use core::any::TypeId;

use fraktor_actor_kernel::kernel::{actor::logging::LogLevel, drop_one_by_one::DropOneByOne};
use fraktor_stream_domain::attributes::{AttributeEntry, AttributeKind, AttributeLookup};

use crate::kernel::{error::StreamError, stage::CancellationStrategy, supervision::SupervisionDecider, sync::Arc};

mod async_boundary_attribute;
mod attribute;
mod cancellation_strategy_attribute;
mod dispatcher_attribute;
mod input_buffer_attribute;
mod log_levels_attribute;
mod max_fixed_buffer_size_attribute;
mod name_attribute;
mod nested_materialization_cancellation_policy;
mod stream_attributes;
mod subscription_timeout_attribute;
mod subscription_timeout_mode;
mod supervision_strategy_attribute;
mod sync_processing_limit_attribute;
mod unbatched_input_attribute;

#[cfg(test)]
#[path = "attributes_test.rs"]
mod tests;

use alloc::format;

pub use async_boundary_attribute::AsyncBoundaryAttribute;
pub use attribute::Attribute;
pub use cancellation_strategy_attribute::CancellationStrategyAttribute;
pub use dispatcher_attribute::DispatcherAttribute;
pub use input_buffer_attribute::InputBufferAttribute;
pub use log_levels_attribute::LogLevelsAttribute;
pub use max_fixed_buffer_size_attribute::MaxFixedBufferSizeAttribute;
pub use name_attribute::NameAttribute;
pub use nested_materialization_cancellation_policy::NestedMaterializationCancellationPolicy;
pub use stream_attributes::StreamAttributes;
pub use subscription_timeout_attribute::SubscriptionTimeoutAttribute;
pub use subscription_timeout_mode::SubscriptionTimeoutMode;
pub use supervision_strategy_attribute::SupervisionStrategyAttribute;
pub use sync_processing_limit_attribute::SyncProcessingLimitAttribute;
pub use unbatched_input_attribute::UnbatchedInputAttribute;

/// Ordered collection of stream attributes, most-specific first (`Attributes.scala:54-383`).
///
/// The last owner of an attribute drops it. Pekko leaves the attributes to the garbage collector, which
/// fails nobody. So each attribute goes by itself, and a panic of its `Drop` stays inside.
#[derive(Debug, Clone)]
pub struct Attributes {
  attribute_list: DropOneByOne<Vec<Arc<dyn Attribute>>>,
  mandatory_map: DropOneByOne<BTreeMap<TypeId, Arc<dyn Attribute>>>,
}

impl Attributes {
  /// Returns an empty attribute set.
  #[must_use]
  pub const fn none() -> Self {
    Self { attribute_list: DropOneByOne(Vec::new()), mandatory_map: DropOneByOne(BTreeMap::new()) }
  }

  /// Returns the default mandatory attributes used by `StreamMaterializer`.
  ///
  /// # Panics
  /// Panics if the built-in input buffer sizes fail validation.
  #[must_use]
  pub fn defaults() -> Self {
    let Ok(input_buf) = InputBufferAttribute::new(4, 16) else {
      panic!("default input buffer sizes (4, 16) are valid");
    };
    Self::none()
      .and_attribute(input_buf)
      .and_attribute(DispatcherAttribute::new(DispatcherAttribute::DEFAULT_DISPATCHER))
      .and_attribute(SyncProcessingLimitAttribute::new(SyncProcessingLimitAttribute::DEFAULT_LIMIT))
      .and_attribute(MaxFixedBufferSizeAttribute::new(MaxFixedBufferSizeAttribute::DEFAULT_SIZE))
      .and_attribute(SubscriptionTimeoutAttribute::new(
        SubscriptionTimeoutMode::Cancel,
        SubscriptionTimeoutAttribute::DEFAULT_TIMEOUT_MILLIS,
      ))
      .and_attribute(NestedMaterializationCancellationPolicy::DEFAULT)
  }

  /// Creates an `Attributes` containing a single attribute.
  #[must_use]
  pub fn from_attribute<A: Attribute>(attr: A) -> Self {
    Self::none().and_attribute(attr)
  }

  /// Creates an `Attributes` with a single [`NameAttribute`].
  #[must_use]
  pub fn name(name: impl Into<String>) -> Self {
    Self::from_attribute(NameAttribute::new(name))
  }

  /// Creates an `Attributes` with a single [`AsyncBoundaryAttribute`].
  #[must_use]
  pub fn async_boundary() -> Self {
    Self::from_attribute(AsyncBoundaryAttribute)
  }

  /// Disables sender-side batching for asynchronous inputs of the receiving stage.
  #[must_use]
  pub fn unbatched_input() -> Self {
    Self::from_attribute(UnbatchedInputAttribute)
  }

  /// Returns whether this input carries [`UnbatchedInputAttribute`].
  #[must_use]
  pub fn is_unbatched_input(&self) -> bool {
    self.get::<UnbatchedInputAttribute>().is_some()
  }

  /// Creates an `Attributes` with a single [`DispatcherAttribute`].
  #[must_use]
  pub fn dispatcher(dispatcher: impl Into<String>) -> Self {
    Self::from_attribute(DispatcherAttribute::new(dispatcher))
  }

  /// Creates an `Attributes` with [`DispatcherAttribute::io_dispatcher`]
  /// (`ActorAttributes.IODispatcher`, `Attributes.scala:833`, `Stages.scala:28`).
  #[must_use]
  pub fn io_dispatcher() -> Self {
    Self::from_attribute(DispatcherAttribute::io_dispatcher())
  }

  /// Creates an `Attributes` with a single [`SupervisionStrategyAttribute`]
  /// (`ActorAttributes.supervisionStrategy`).
  #[must_use]
  pub fn supervision_strategy(decider: SupervisionDecider) -> Self {
    Self::from_attribute(SupervisionStrategyAttribute::new(decider))
  }

  /// Creates an `Attributes` with a single [`CancellationStrategyAttribute`]
  /// (`Attributes.CancellationStrategy`).
  #[must_use]
  pub fn cancellation_strategy(strategy: CancellationStrategy) -> Self {
    Self::from_attribute(CancellationStrategyAttribute::new(strategy))
  }

  /// Creates an `Attributes` with a single [`LogLevelsAttribute`] (`Attributes.logLevels`).
  #[must_use]
  pub fn log_levels(on_element: LogLevel, on_finish: LogLevel, on_failure: LogLevel) -> Self {
    Self::from_attribute(LogLevelsAttribute::new(on_element, on_finish, on_failure))
  }

  /// Returns the effective [`LogLevelsAttribute`], defaulting to `DefaultLogLevels`
  /// (`Debug`, `Debug`, `Error`).
  #[must_use]
  pub fn effective_log_levels(&self) -> LogLevelsAttribute {
    self.get::<LogLevelsAttribute>().copied().unwrap_or_default()
  }

  /// Returns the effective [`SupervisionDecider`], defaulting to `Supervision.stoppingDecider`.
  #[must_use]
  pub fn supervision_decider(&self) -> SupervisionDecider {
    self.get::<SupervisionStrategyAttribute>().map(|attr| attr.decider().clone()).unwrap_or_default()
  }

  /// Returns the effective [`CancellationStrategy`], defaulting to `PropagateFailure`.
  #[must_use]
  pub fn effective_cancellation_strategy(&self) -> CancellationStrategy {
    self.get::<CancellationStrategyAttribute>().map(CancellationStrategyAttribute::strategy).unwrap_or_default()
  }

  /// Creates an `Attributes` with a validated [`InputBufferAttribute`].
  ///
  /// # Errors
  /// Returns an error if the initial size is zero or exceeds the maximum, or the maximum is not a power of two.
  pub fn input_buffer(initial: u32, max: u32) -> Result<Self, StreamError> {
    let attr = InputBufferAttribute::new(initial, max)
      .map_err(|err| StreamError::from_message(format!("invalid input buffer: {err:?}")))?;
    Ok(Self::from_attribute(attr))
  }

  /// Combines `self` (outer / less specific) with `other` (inner / more specific)
  /// (`Attributes.scala:179-192`).
  #[must_use]
  pub fn and(&self, other: &Self) -> Self {
    if other.attribute_list.is_empty() && other.mandatory_map.is_empty() {
      return self.clone();
    }
    if self.attribute_list.is_empty() && self.mandatory_map.is_empty() {
      return other.clone();
    }
    let mut attribute_list = Vec::with_capacity(other.attribute_list.len() + self.attribute_list.len());
    attribute_list.extend(other.attribute_list.iter().cloned());
    attribute_list.extend(self.attribute_list.iter().cloned());
    let mut mandatory_map = self.mandatory_map.clone();
    for (type_id, attr) in other.mandatory_map.iter() {
      let prev = mandatory_map.insert(*type_id, attr.clone());
      drop(prev);
    }
    Self { attribute_list: DropOneByOne(attribute_list), mandatory_map }
  }

  /// Prepends a single more-specific attribute (`Attributes.scala:198-205`).
  #[must_use]
  pub fn and_attribute<A: Attribute>(&self, attr: A) -> Self {
    let arc: Arc<dyn Attribute> = Arc::from(Box::new(attr) as Box<dyn Attribute>);
    // The list owns the attribute before the code of the user runs, and drops it with care if that
    // code panics.
    let mut attribute_list = DropOneByOne(Vec::with_capacity(self.attribute_list.len() + 1));
    attribute_list.push(arc);
    attribute_list.extend(self.attribute_list.iter().cloned());
    let mut mandatory_map = self.mandatory_map.clone();
    if attribute_list[0].is_mandatory() {
      let prev = mandatory_map.insert(attribute_list[0].attribute_type_id(), attribute_list[0].clone());
      drop(prev);
    }
    Self { attribute_list, mandatory_map }
  }

  /// Returns the most-specific (head-most) attribute of type `A` (`Attributes.scala:126-145`).
  ///
  /// Built-in kinds are chosen by [`AttributeLookup::resolve_most_specific`]; user-defined
  /// ([`AttributeKind::Custom`]) types by their concrete type.
  #[must_use]
  pub fn get<A: Attribute>(&self) -> Option<&A> {
    match A::kind() {
      | AttributeKind::Custom => self.attribute_list.iter().find_map(|a| a.as_any().downcast_ref::<A>()),
      | kind => self.downcast_at(AttributeLookup::resolve_most_specific(&self.entries_of::<A>(), kind)),
    }
  }

  /// Returns the least-specific (tail-most) attribute of type `A` (`Attributes.scala:331-347`).
  ///
  /// Built-in kinds are chosen by [`AttributeLookup::resolve_least_specific`]; user-defined
  /// ([`AttributeKind::Custom`]) types by their concrete type.
  #[must_use]
  pub fn get_first<A: Attribute>(&self) -> Option<&A> {
    match A::kind() {
      | AttributeKind::Custom => self.attribute_list.iter().rev().find_map(|a| a.as_any().downcast_ref::<A>()),
      | kind => self.downcast_at(AttributeLookup::resolve_least_specific(&self.entries_of::<A>(), kind)),
    }
  }

  /// Returns the mandatory attribute of exact type `A`, or fails if absent
  /// (`Attributes.scala:153-163`).
  ///
  /// # Errors
  /// Returns an error if the requested attribute is absent.
  pub fn mandatory_attribute<A: Attribute>(&self) -> Result<&A, StreamError> {
    let type_id = TypeId::of::<A>();
    self
      .mandatory_map
      .get(&type_id)
      .and_then(|a| a.as_any().downcast_ref::<A>())
      .ok_or_else(|| StreamError::from_message("mandatory attribute is missing"))
  }

  /// Returns all attributes of type `A` in most-specific-first order (`Attributes.scala:300-303`).
  #[must_use]
  pub fn filtered<A: Attribute>(&self) -> Vec<&A> {
    self.attribute_list.iter().filter_map(|a| a.as_any().downcast_ref::<A>()).collect()
  }

  /// Concatenates all [`NameAttribute`] values from outermost (least-specific) to innermost
  /// separated by `-` (`Attributes.scala:210-226`).
  #[must_use]
  pub fn name_lifted(&self) -> Option<String> {
    let mut joined = String::new();
    for attr in self.attribute_list.iter().rev() {
      if let Some(name) = attr.as_any().downcast_ref::<NameAttribute>() {
        if !joined.is_empty() {
          joined.push('-');
        }
        joined.push_str(name.name());
      }
    }
    if joined.is_empty() {
      None
    } else {
      Some(joined)
    }
  }

  /// Returns `true` iff this attribute set contains [`AsyncBoundaryAttribute`] or
  /// [`DispatcherAttribute`], delegated to [`AttributeLookup::is_async`]
  /// (`Attributes.scala:86-92`).
  #[must_use]
  pub fn is_async(&self) -> bool {
    AttributeLookup::is_async(&self.entries())
  }

  /// Projects the attribute list onto domain entries whose `value_id` is the list index.
  fn entries(&self) -> Vec<AttributeEntry> {
    self
      .attribute_list
      .iter()
      .enumerate()
      .map(|(idx, attr)| AttributeEntry::new(attr.attribute_kind(), idx as u32))
      .collect()
  }

  /// Projects only the attributes of concrete type `A`, keeping their list indices, so a
  /// user-defined attribute that reports a built-in kind cannot hide an attribute of type `A`.
  fn entries_of<A: Attribute>(&self) -> Vec<AttributeEntry> {
    self
      .attribute_list
      .iter()
      .enumerate()
      .filter(|(_, attr)| attr.as_any().is::<A>())
      .map(|(idx, attr)| AttributeEntry::new(attr.attribute_kind(), idx as u32))
      .collect()
  }

  /// Downcasts the attribute at the list index chosen by the domain lookup.
  fn downcast_at<A: Attribute>(&self, index: Option<u32>) -> Option<&A> {
    self.attribute_list.get(usize::try_from(index?).ok()?)?.as_any().downcast_ref::<A>()
  }

  /// Returns the underlying most-specific-first attribute slice.
  #[must_use]
  pub fn attribute_list(&self) -> &[Arc<dyn Attribute>] {
    &self.attribute_list
  }

  /// Projects mandatory buffer and timeout attributes into [`StreamAttributes`].
  #[must_use]
  pub fn to_stream_attributes(&self) -> StreamAttributes {
    let mut out = StreamAttributes::defaults();
    if let Some(buf) = self.get::<InputBufferAttribute>() {
      if let Ok(updated) = out.with_input_buffer(buf.initial(), buf.max()) {
        out = updated;
      }
    }
    if let Some(timeout) = self.get::<SubscriptionTimeoutAttribute>() {
      out =
        out.with_subscription_timeout_mode(timeout.mode()).with_subscription_timeout_millis(timeout.timeout_millis());
    }
    out
  }
}

impl Default for Attributes {
  fn default() -> Self {
    Self::none()
  }
}
