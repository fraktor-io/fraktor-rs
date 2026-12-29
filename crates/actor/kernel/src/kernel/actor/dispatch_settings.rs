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

//! Dispatcher and mailbox definitions, given as typed values.
//!
//! Mirrors the dispatcher and mailbox resolution of
//! `org.apache.pekko.dispatch.Mailboxes`: a dispatcher names a mailbox,
//! a mailbox may be an alias of another, and the stash capacity falls
//! back mailbox, then dispatcher, then the default.

mod capacity_limit;
mod dispatch_resolution_error;
mod mailbox_definition;
mod mailbox_kind;
mod mailbox_limits;
mod mailbox_requirement;
mod mailbox_semantics;
mod push_timeout;

pub use capacity_limit::CapacityLimit;
pub use dispatch_resolution_error::DispatchResolutionError;
pub use mailbox_definition::MailboxDefinition;
pub use mailbox_kind::MailboxKind;
pub(crate) use mailbox_limits::MailboxLimits;
pub use mailbox_requirement::MailboxRequirement;
pub use mailbox_semantics::MailboxSemantics;
pub use push_timeout::PushTimeout;

use alloc::{
  borrow::Cow,
  collections::BTreeMap,
  string::{String, ToString},
  vec::Vec,
};

use fraktor_actor_domain::dispatch::DispatcherLookupVerdict;
use fraktor_actor_port::executor::ExecutorSettings;

use crate::kernel::{
  actor::setup::Setup,
  dispatch::{DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID},
};

#[cfg(test)]
#[path = "dispatch_settings_test.rs"]
mod tests;

/// The original's `Mailboxes.DefaultMailboxId`.
use alloc::format;
use alloc::vec;
pub(crate) const DEFAULT_MAILBOX_ID: &str = "pekko.actor.default-mailbox";

/// The `mailbox-capacity` of `default-mailbox` in Pekko's `reference.conf`.
pub(crate) const DEFAULT_BOUNDED_MAILBOX_CAPACITY: usize = 1000;

const SINGLE_CONSUMER: &str = "org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox";
const NON_BLOCKING: &str = "org.apache.pekko.dispatch.NonBlockingBoundedMailbox";
const UNBOUNDED_QUEUE: &str = "pekko.actor.mailbox.unbounded-queue-based";
const BOUNDED_QUEUE: &str = "pekko.actor.mailbox.bounded-queue-based";
const UNBOUNDED_DEQUE: &str = "pekko.actor.mailbox.unbounded-deque-based";
const BOUNDED_DEQUE: &str = "pekko.actor.mailbox.bounded-deque-based";
const UNBOUNDED_CONTROL_AWARE: &str = "pekko.actor.mailbox.unbounded-control-aware-queue-based";
const BOUNDED_CONTROL_AWARE: &str = "pekko.actor.mailbox.bounded-control-aware-queue-based";
const LOGGER_QUEUE: &str = "pekko.actor.mailbox.logger-queue";
const TYPED_DEFAULT_MAILBOX: &str = "pekko.actor.typed.default-mailbox";
const STREAM_DEFAULT_MAILBOX: &str = "pekko.stream.materializer.mailbox";
/// The ids that stream's `reference.conf:35, 204` aliases to
/// `pekko.actor.default-blocking-io-dispatcher` by default. Each names that
/// dispatcher itself, so an alias of the user for one leaves the other as it is.
const STREAM_BLOCKING_IO_DISPATCHERS: [&str; 2] =
  ["pekko.stream.materializer.blocking-io-dispatcher", "pekko.stream.default-blocking-io-dispatcher"];

static BUILTIN_MAILBOX_KINDS: &[(&str, MailboxKind)] = &[
  ("unbounded", MailboxKind::Unbounded),
  ("bounded", MailboxKind::Bounded),
  (SINGLE_CONSUMER, MailboxKind::SingleConsumerOnlyUnboundedMailbox),
  (NON_BLOCKING, MailboxKind::NonBlockingBoundedMailbox),
  (UNBOUNDED_QUEUE, MailboxKind::Unbounded),
  (BOUNDED_QUEUE, MailboxKind::Bounded),
  (UNBOUNDED_DEQUE, MailboxKind::UnboundedDeque),
  (BOUNDED_DEQUE, MailboxKind::BoundedDeque),
  (UNBOUNDED_CONTROL_AWARE, MailboxKind::UnboundedControlAware),
  (BOUNDED_CONTROL_AWARE, MailboxKind::BoundedControlAware),
  (LOGGER_QUEUE, MailboxKind::Logger),
  // `pekko.actor.typed.default-mailbox` of actor-typed's `reference.conf`,
  // a `SingleConsumerOnlyUnboundedMailbox`.
  (TYPED_DEFAULT_MAILBOX, MailboxKind::SingleConsumerOnlyUnboundedMailbox),
  // `pekko.stream.materializer.mailbox` of stream's `reference.conf:28-30`,
  // a `SingleConsumerOnlyUnboundedMailbox`.
  (STREAM_DEFAULT_MAILBOX, MailboxKind::SingleConsumerOnlyUnboundedMailbox),
];

/// The original's `MaxDispatcherAliasDepth`.
const MAX_ALIAS_DEPTH: usize = 20;

/// Dispatcher and mailbox definitions and aliases, as typed values.
///
/// Mirrors the dispatcher and mailbox sections of Pekko's configuration
/// (the `Mailboxes` resolution), with the HOCON text replaced by values.
/// The settings travel as a [`Setup`] inside an
/// [`ActorSystemSetup`](crate::kernel::actor::setup::ActorSystemSetup), and the
/// executor resolves the definition of each actor when it is spawned;
/// later changes do not reach actors that already run.
#[derive(Clone, Debug, Default)]
pub struct DispatchSettings {
  dispatchers: BTreeMap<String, MailboxDefinition>,
  mailboxes: BTreeMap<String, MailboxDefinition>,
  dispatcher_aliases: BTreeMap<String, String>,
  dispatcher_mailbox_kinds: BTreeMap<String, MailboxKind>,
  dispatcher_mailbox_requirements: BTreeMap<String, MailboxRequirement>,
  dispatcher_executor_settings: BTreeMap<String, ExecutorSettings>,
  mailbox_kinds: BTreeMap<String, MailboxKind>,
  mailbox_requirements: Vec<(MailboxRequirement, String)>,
  custom_mailbox_requirements: BTreeMap<String, Vec<MailboxRequirement>>,
}

impl DispatchSettings {
  /// The prefix of a mailbox name that names a bounded mailbox by its
  /// capacity alone: `bounded-capacity:N`.
  ///
  /// Mirrors `Mailboxes.BoundedCapacityPrefix` (`Mailboxes.scala:43`), the
  /// name typed `MailboxSelector.bounded(N)` hands the classic side.
  pub const BOUNDED_CAPACITY_PREFIX: &'static str = "bounded-capacity:";

  /// Creates settings with the built-in mailbox definitions.
  pub fn new() -> Self {
    Self::default()
  }

  /// Defines the dispatcher `name`.
  ///
  /// A name is either a definition or an alias, never both: defining
  /// a name drops an alias of the same name, and aliasing a name
  /// drops its definition. The later registration wins.
  pub fn define_dispatcher(&mut self, name: &str, definition: MailboxDefinition) -> &mut Self {
    self.dispatcher_aliases.remove(name);
    self.dispatchers.insert(String::from(name), definition);
    self
  }

  /// Defines the mailbox `name`.
  ///
  /// Defining a name replaces the definition it held before: the
  /// later registration wins. Mailboxes have no aliases: the
  /// original reads a mailbox's configuration with `getConfig(id)`
  /// directly, so a string alias never resolves.
  pub fn define_mailbox(&mut self, name: &str, definition: MailboxDefinition) -> &mut Self {
    self.mailboxes.insert(String::from(name), definition);
    self
  }

  /// Makes the dispatcher name `alias` another name for `target`.
  ///
  /// Aliasing a name drops a definition of the same name, as
  /// [`define_dispatcher`](Self::define_dispatcher) drops an alias:
  /// the later registration wins.
  pub fn alias_dispatcher(&mut self, alias: &str, target: &str) -> &mut Self {
    self.dispatchers.remove(alias);
    self.dispatcher_mailbox_kinds.remove(alias);
    self.dispatcher_mailbox_requirements.remove(alias);
    self.dispatcher_executor_settings.remove(alias);
    self.dispatcher_aliases.insert(String::from(alias), String::from(target));
    self
  }

  /// Sets the [`MailboxKind`] for mailbox `name`.
  ///
  /// Ensures `name` is registered in the mailbox table (preserving any
  /// existing [`MailboxDefinition`]) and records `kind` as its queue type.
  pub fn set_mailbox_kind(&mut self, name: &str, kind: MailboxKind) -> &mut Self {
    self.mailboxes.entry(String::from(name)).or_default();
    self.mailbox_kinds.insert(String::from(name), kind);
    self
  }

  /// Sets the [`MailboxKind`] for dispatcher `name` (mirrors a dispatcher
  /// section's `mailbox-type`).
  ///
  /// Drops any alias of the same name, ensures `name` is registered in the
  /// dispatcher table (preserving any existing [`MailboxDefinition`]), and
  /// records `kind` as its queue type.
  pub fn set_dispatcher_mailbox_kind(&mut self, name: &str, kind: MailboxKind) -> &mut Self {
    self.dispatcher_aliases.remove(name);
    self.dispatchers.entry(String::from(name)).or_default();
    self.dispatcher_mailbox_kinds.insert(String::from(name), kind);
    self
  }

  /// Sets the queue requirement for dispatcher `name`.
  ///
  /// Registers the dispatcher if needed and replaces an alias at `name`.
  pub fn set_dispatcher_mailbox_requirement(&mut self, name: &str, requirement: MailboxRequirement) -> &mut Self {
    self.dispatcher_aliases.remove(name);
    self.dispatchers.entry(String::from(name)).or_default();
    self.dispatcher_mailbox_requirements.insert(String::from(name), requirement);
    self
  }

  /// Sets the [`ExecutorSettings`] for dispatcher `name` (mirrors a dispatcher
  /// section's `executor`, `fork-join-executor`, `thread-pool-executor`, and
  /// `throughput` keys in `Dispatchers.scala:218-232`).
  ///
  /// Drops any alias of the same name, ensures `name` is registered in the
  /// dispatcher table (preserving any existing [`MailboxDefinition`]), and
  /// records `settings`.
  pub fn set_dispatcher_executor_settings(&mut self, name: &str, settings: ExecutorSettings) -> &mut Self {
    self.dispatcher_aliases.remove(name);
    self.dispatchers.entry(String::from(name)).or_default();
    self.dispatcher_executor_settings.insert(String::from(name), settings);
    self
  }

  /// Gives `requirement` a mailbox name in the `mailbox.requirements` table.
  ///
  /// Replaces any previous binding for the same requirement, including the
  /// built-in binding. The selected mailbox is checked at actor creation.
  pub fn bind_mailbox_requirement(&mut self, requirement: MailboxRequirement, mailbox: &str) -> &mut Self {
    if let Some((_, name)) = self.mailbox_requirements.iter_mut().find(|(key, _)| *key == requirement) {
      *name = String::from(mailbox);
    } else {
      self.mailbox_requirements.push((requirement, String::from(mailbox)));
    }
    self
  }

  /// Declares the additional requirements satisfied by custom queue `semantics`.
  ///
  /// `semantics` names the label in [`MailboxSemantics::Custom`]. The
  /// declaration replaces the previous list for that label. Include every
  /// capability of the custom queue that dispatchers or actors can require.
  pub fn declare_custom_mailbox_requirements(
    &mut self,
    semantics: &str,
    requirements: Vec<MailboxRequirement>,
  ) -> &mut Self {
    self.custom_mailbox_requirements.insert(String::from(semantics), requirements);
    self
  }

  pub(crate) fn mailbox_kind(&self, name: &str) -> Option<&MailboxKind> {
    if Self::bounded_capacity(name).is_some() {
      return Self::builtin_mailbox_kind(BOUNDED_QUEUE);
    }
    self.mailbox_kinds.get(name).or_else(|| Self::builtin_mailbox_kind(name))
  }

  /// Resolves a built-in mailbox name or single-consumer `mailbox-type` class name.
  pub fn builtin_mailbox_kind(name: &str) -> Option<&'static MailboxKind> {
    BUILTIN_MAILBOX_KINDS.iter().find_map(|(id, kind)| (*id == name).then_some(kind))
  }

  /// The capacity of a `bounded-capacity:N` name, read as the original's
  /// `id.split(':')(1).toInt`: the second `:`-separated part must be an
  /// `i32`. A negative one is refused as `BoundedMailbox` does, and zero as
  /// the bounded queue does when the mailbox is created.
  fn bounded_capacity(name: &str) -> Option<CapacityLimit> {
    if !name.starts_with(Self::BOUNDED_CAPACITY_PREFIX) {
      return None;
    }
    let capacity = name.split(':').nth(1)?.parse::<i32>().ok()?;
    let capacity = usize::try_from(capacity).ok().filter(|capacity| *capacity > 0)?;
    Some(CapacityLimit::from_count(capacity))
  }

  /// The concrete id that `pekko.actor.default-dispatcher` resolves to when
  /// aliased in this table, or `DEFAULT_DISPATCHER_ID` itself otherwise.
  fn default_dispatcher_id(&self) -> &str {
    match self.resolve_dispatcher_with_fallback(DEFAULT_DISPATCHER_ID, |_| false) {
      | Ok(Some((terminal, _))) => terminal,
      | _ => DEFAULT_DISPATCHER_ID,
    }
  }

  /// Resolves the `mailbox-type` for a named dispatcher `name` as
  /// `Mailboxes.getMailboxType` does (`Dispatchers.scala:225-232`,
  /// `Mailboxes.scala:168-192,227-237,272-278`):
  ///
  /// - `hasMailboxType` is true when either `name` or the default dispatcher sets `mailbox-type`
  ///   (via `Dispatchers.config` fallback).
  /// - When `hasMailboxType` is true, `lookup(name)` reads `Mailboxes.config(name)`, which falls
  ///   back to `default-mailbox` (`defaultMailboxConfig`), not `defaultDispatcherConfig`.
  pub(crate) fn dispatcher_mailbox_kind(&self, name: &str, capacity: CapacityLimit) -> Option<Cow<'_, MailboxKind>> {
    if let Some(kind) = self.dispatcher_mailbox_kinds.get(name) {
      return Some(Cow::Borrowed(kind));
    }
    if self.dispatcher_mailbox_kinds.contains_key(self.default_dispatcher_id()) {
      return Some(self.kind_with_capacity(DEFAULT_MAILBOX_ID, capacity));
    }
    None
  }

  pub(crate) fn dispatcher_executor_settings(&self, name: &str) -> Option<ExecutorSettings> {
    self.dispatcher_executor_settings.get(name).copied()
  }

  /// Returns the `mailbox-requirement` configured for dispatcher `name`,
  /// falling back to the default dispatcher's requirement
  /// (`Dispatchers.scala:225-232`, `Mailboxes.scala:164-166`).
  pub(crate) fn dispatcher_mailbox_requirement(
    &self,
    name: &str,
    balancing: bool,
  ) -> Result<Option<&MailboxRequirement>, String> {
    let requirement = self
      .dispatcher_mailbox_requirements
      .get(name)
      .or_else(|| self.dispatcher_mailbox_requirements.get(self.default_dispatcher_id()));
    if !balancing {
      return Ok(requirement);
    }
    let requirement = requirement.unwrap_or(&MailboxRequirement::MultipleConsumer);
    // Pekko's control-aware requirement traits inherit MultipleConsumerSemantics
    // via QueueBasedMessageQueue (Mailbox.scala:538, 897, 918-923).
    let supported = match requirement {
      | MailboxRequirement::MultipleConsumer
      | MailboxRequirement::ControlAware
      | MailboxRequirement::Semantics(
        MailboxSemantics::UnboundedControlAware | MailboxSemantics::BoundedControlAware,
      ) => true,
      | MailboxRequirement::Semantics(MailboxSemantics::Custom(name)) => self
        .custom_mailbox_requirements
        .get(name.as_ref())
        .is_some_and(|capabilities| capabilities.contains(&MailboxRequirement::MultipleConsumer)),
      | _ => false,
    };
    if supported {
      Ok(Some(requirement))
    } else {
      Err(format!("BalancingDispatcher [{name}] requires multiple consumer semantics, got [{requirement:?}]"))
    }
  }

  pub(crate) fn select_mailbox<'a>(
    &'a self,
    mailbox: Option<&str>,
    dispatcher_kind: Option<Cow<'a, MailboxKind>>,
    actor_requirement: Option<&MailboxRequirement>,
    dispatcher_requirement: Option<&MailboxRequirement>,
    capacity: CapacityLimit,
    push_timeout: PushTimeout,
  ) -> Result<(Cow<'a, MailboxKind>, CapacityLimit, PushTimeout), String> {
    let explicit = match mailbox.filter(|name| !name.is_empty()) {
      | Some(name) => Some(self.kind_with_capacity(name, capacity)),
      | None => dispatcher_kind,
    };
    if let Some(kind) = explicit {
      self.verify_mailbox_requirements(&kind, actor_requirement, dispatcher_requirement)?;
      return Ok((kind, capacity, push_timeout));
    }
    if let Some(requirement) = actor_requirement {
      let mailbox = self.select_by_requirement(requirement, actor_requirement, dispatcher_requirement);
      if mailbox.is_ok() || dispatcher_requirement.is_none() {
        return mailbox;
      }
    }
    if let Some(requirement) = dispatcher_requirement {
      return self.select_by_requirement(requirement, actor_requirement, dispatcher_requirement);
    }
    Ok((self.kind_with_capacity(DEFAULT_MAILBOX_ID, capacity), capacity, push_timeout))
  }

  fn select_by_requirement(
    &self,
    requirement: &MailboxRequirement,
    actor_requirement: Option<&MailboxRequirement>,
    dispatcher_requirement: Option<&MailboxRequirement>,
  ) -> Result<(Cow<'_, MailboxKind>, CapacityLimit, PushTimeout), String> {
    let name = self
      .mailbox_requirements
      .iter()
      .find_map(|(key, name)| (key == requirement).then_some(name.as_str()))
      .or_else(|| Self::default_mailbox_for(requirement))
      .ok_or_else(|| format!("Mailbox Mapping for [{requirement:?}] not configured"))?;
    let definition = self.resolve_mailbox(name).map_err(|error| error.to_string())?;
    if definition.is_none() && name != DEFAULT_MAILBOX_ID {
      return Err(format!("Mailbox Type [{name}] not configured"));
    }
    let capacity = definition.and_then(|definition| definition.mailbox_capacity).unwrap_or(CapacityLimit::Unlimited);
    let default_timeout = self.mailboxes.get(DEFAULT_MAILBOX_ID).and_then(|default| default.push_timeout);
    let push_timeout = PushTimeout::resolve(
      definition.and_then(|definition| definition.push_timeout),
      default_timeout,
      Self::bounded_capacity(name).is_some(),
    );
    let kind = self.kind_with_capacity(name, capacity);
    self.verify_mailbox_requirements(&kind, actor_requirement, dispatcher_requirement)?;
    Ok((kind, capacity, push_timeout))
  }

  fn kind_with_capacity(&self, name: &str, capacity: CapacityLimit) -> Cow<'_, MailboxKind> {
    match self.mailbox_kind(name) {
      | Some(kind) => Cow::Borrowed(kind),
      | None => Cow::Owned(match capacity {
        | CapacityLimit::Unlimited => MailboxKind::Unbounded,
        | CapacityLimit::Limited(_) => MailboxKind::Bounded,
      }),
    }
  }

  fn verify_mailbox_requirements(
    &self,
    kind: &MailboxKind,
    actor_requirement: Option<&MailboxRequirement>,
    dispatcher_requirement: Option<&MailboxRequirement>,
  ) -> Result<(), String> {
    let semantics = kind.semantics();
    let custom_requirements = match &semantics {
      | MailboxSemantics::Custom(name) => self.custom_mailbox_requirements.get(name.as_ref()),
      | _ => None,
    };
    for (owner, requirement) in [("dispatcher", dispatcher_requirement), ("actor", actor_requirement)] {
      if let Some(requirement) = requirement {
        if !semantics.satisfies(requirement)
          && !custom_requirements.is_some_and(|capabilities| capabilities.contains(requirement))
        {
          return Err(format!(
            "produced message queue type [{semantics:?}] does not fulfill requirement for {owner} [{requirement:?}]"
          ));
        }
      }
    }
    Ok(())
  }

  /// Returns what an actor with `requirement` requires and gets instead when
  /// its dispatcher gives it a queue of `kind`, or `None` when that fulfills
  /// the requirement.
  pub(crate) fn queue_mismatch(&self, kind: &MailboxKind, requirement: &MailboxRequirement) -> Option<String> {
    self
      .verify_mailbox_requirements(kind, Some(requirement), None)
      .err()
      .map(|_| format!("requires mailbox type [{requirement:?}] got [{:?}]", kind.semantics()))
  }

  fn default_mailbox_for(requirement: &MailboxRequirement) -> Option<&'static str> {
    match requirement {
      | MailboxRequirement::MultipleConsumer | MailboxRequirement::Semantics(MailboxSemantics::Unbounded) => {
        Some(UNBOUNDED_QUEUE)
      },
      | MailboxRequirement::Semantics(MailboxSemantics::Bounded) => Some(BOUNDED_QUEUE),
      | MailboxRequirement::Deque | MailboxRequirement::Semantics(MailboxSemantics::UnboundedDeque) => {
        Some(UNBOUNDED_DEQUE)
      },
      | MailboxRequirement::Semantics(MailboxSemantics::BoundedDeque) => Some(BOUNDED_DEQUE),
      | MailboxRequirement::ControlAware | MailboxRequirement::Semantics(MailboxSemantics::UnboundedControlAware) => {
        Some(UNBOUNDED_CONTROL_AWARE)
      },
      | MailboxRequirement::Semantics(MailboxSemantics::BoundedControlAware) => Some(BOUNDED_CONTROL_AWARE),
      | MailboxRequirement::Semantics(MailboxSemantics::SingleConsumerUnbounded) => Some(SINGLE_CONSUMER),
      | MailboxRequirement::Semantics(MailboxSemantics::Logger) => Some(LOGGER_QUEUE),
      | MailboxRequirement::Semantics(MailboxSemantics::Custom(_)) => None,
    }
  }

  /// Resolves the dispatcher `name`, following aliases.
  ///
  /// # Errors
  ///
  /// Returns [`DispatchResolutionError`] for an alias cycle, an alias
  /// whose target is not defined, or a chain longer than 20. A name
  /// that is neither defined nor an alias resolves to `Ok(None)`.
  pub fn resolve_dispatcher(&self, name: &str) -> Result<Option<MailboxDefinition>, DispatchResolutionError> {
    self
      .resolve_dispatcher_with_fallback(name, |_| false)
      .map(|resolved| resolved.and_then(|(_, definition)| definition))
  }

  /// Resolves the dispatcher `name`, following aliases and accepting a
  /// terminal target recognized by `fallback_exists` (such as the
  /// system's `Dispatchers` table).
  ///
  /// Returns `Ok(None)` when `name` is neither defined nor an alias in
  /// this table. When `name` resolves to a local definition, returns
  /// `Ok(Some((terminal_id, Some(definition))))`. When an alias chain
  /// terminates at a name accepted by `fallback_exists`, returns
  /// `Ok(Some((terminal_id, None)))`.
  pub(crate) fn resolve_dispatcher_with_fallback<'a>(
    &'a self,
    name: &'a str,
    fallback_exists: impl Fn(&str) -> bool,
  ) -> Result<Option<(&'a str, Option<MailboxDefinition>)>, DispatchResolutionError> {
    let mut current = name;
    // The names reached through an alias. Most names are none.
    let mut followed: vec::Vec<&str> = vec::Vec::new();
    loop {
      if let Some(definition) = self.dispatchers.get(current) {
        return Ok(Some((current, Some(*definition))));
      }
      let configured_alias = self.dispatcher_aliases.get(current).map(String::as_str);
      let is_stream_blocking_io = STREAM_BLOCKING_IO_DISPATCHERS.contains(&current);
      let follows_builtin = DispatcherLookupVerdict::follows_builtin_blocking_io_alias(
        is_stream_blocking_io,
        configured_alias.is_some(),
        is_stream_blocking_io && fallback_exists(current),
        is_stream_blocking_io
          && (fallback_exists(DEFAULT_BLOCKING_IO_DISPATCHER_ID)
            || self.dispatchers.contains_key(DEFAULT_BLOCKING_IO_DISPATCHER_ID)
            || self.dispatcher_aliases.contains_key(DEFAULT_BLOCKING_IO_DISPATCHER_ID)),
      );
      let next = if follows_builtin { Some(DEFAULT_BLOCKING_IO_DISPATCHER_ID) } else { configured_alias };
      let Some(target) = next else {
        if current == name {
          return Ok(None);
        }
        if fallback_exists(current) {
          return Ok(Some((current, None)));
        }
        return Err(DispatchResolutionError::AliasTargetUnknown { name: String::from(current) });
      };
      if followed.len() >= MAX_ALIAS_DEPTH {
        return Err(DispatchResolutionError::AliasTooDeep { name: String::from(name) });
      }
      if target == name || followed.contains(&target) {
        return Err(DispatchResolutionError::AliasCycle { name: String::from(name) });
      }
      followed.push(target);
      current = target;
    }
  }

  /// Resolves the mailbox `name` to its definition.
  ///
  /// A built-in name is defined by default and can be overridden. A bounded
  /// built-in with no capacity of its own inherits the `default-mailbox`
  /// capacity, which defaults to 1000. Mailboxes do not follow aliases.
  /// An undefined name resolves to `Ok(None)`.
  ///
  /// A `bounded-capacity:N` name is a bounded mailbox of capacity `N` that
  /// refuses a message at once when full, whatever the settings define, as
  /// `Mailboxes.lookupConfigurator` makes `BoundedMailbox(N, Duration.Zero)`
  /// from the name alone (`Mailboxes.scala:220-226`). A name whose capacity is
  /// not a positive `i32` is undefined.
  ///
  /// # Errors
  ///
  /// Never returns an error at present: each [`DispatchResolutionError`]
  /// describes an alias, and mailboxes do not follow aliases.
  pub fn resolve_mailbox(&self, name: &str) -> Result<Option<MailboxDefinition>, DispatchResolutionError> {
    if let Some(capacity) = Self::bounded_capacity(name) {
      return Ok(Some(MailboxDefinition::new(Some(capacity), None).with_push_timeout(PushTimeout::ZERO)));
    }
    let definition = self.mailboxes.get(name).copied();
    let Some(builtin_kind) = Self::builtin_mailbox_kind(name) else {
      return Ok(definition);
    };
    let mut definition = definition.unwrap_or_default();
    let kind = self.mailbox_kinds.get(name).unwrap_or(builtin_kind);
    if kind.is_bounded_builtin() {
      let default_mailbox = self.mailboxes.get(DEFAULT_MAILBOX_ID);
      if definition.mailbox_capacity.is_none() {
        let capacity = default_mailbox
          .and_then(|default| default.mailbox_capacity)
          .unwrap_or(CapacityLimit::from_count(DEFAULT_BOUNDED_MAILBOX_CAPACITY));
        definition.mailbox_capacity = Some(capacity);
      }
      if definition.push_timeout.is_none() {
        definition.push_timeout =
          Some(PushTimeout::resolve(None, default_mailbox.and_then(|default| default.push_timeout), false));
      }
    }
    Ok(Some(definition))
  }

  /// Resolves the two capacities that govern one actor spawned with
  /// the given dispatcher and mailbox names.
  ///
  /// Follows `Mailboxes.getMailboxType` (`Mailboxes.scala:184-200`) for
  /// the mailbox capacity and `Mailboxes.stashCapacityFromConfig`
  /// (`Mailboxes.scala:314-321`) for the stash capacity, after the
  /// `Props.dispatcher` / `Props.mailbox` normalization
  /// (`Props.scala:159-171`):
  ///
  /// - An omitted or empty mailbox is `NoMailboxGiven`. An explicitly named mailbox sets the
  ///   mailbox capacity from [`Self::resolve_mailbox`] (`Unlimited` when unset).
  /// - With no mailbox named, a named dispatcher sets the mailbox capacity as `dispatcher ->
  ///   default-mailbox -> Unlimited`. An omitted dispatcher is `NoDispatcherGiven`, so the mailbox
  ///   capacity comes from `default-mailbox -> Unlimited` and never from the default dispatcher.
  /// - The stash capacity reads the normalized dispatcher, so an omitted dispatcher reads
  ///   `DEFAULT_DISPATCHER_ID`. An explicit custom mailbox falls back as `mailbox -> dispatcher ->
  ///   default-mailbox -> Unlimited`; otherwise `dispatcher -> default-mailbox -> Unlimited`.
  ///
  /// An empty dispatcher name follows this port's contract, not the
  /// original's: a registered `""` definition or alias counts as a named
  /// dispatcher, and an unregistered `""` counts as an omitted one.
  ///
  /// # Errors
  ///
  /// Returns [`DispatchResolutionError`] when the dispatcher's alias
  /// chain is broken, as the `resolve_*` methods report.
  pub fn resolve_capacities(
    &self,
    dispatcher: Option<&str>,
    mailbox: Option<&str>,
  ) -> Result<(CapacityLimit, CapacityLimit), DispatchResolutionError> {
    // `Some(definition)` when a dispatcher is named, `None` for `NoDispatcherGiven`.
    let named = match dispatcher {
      | None => None,
      | Some("") => self.resolve_dispatcher_with_fallback("", |_| false)?.map(|(_, definition)| definition),
      | Some(name) => Some(self.resolve_dispatcher(name)?),
    };
    let runs_on = match named {
      | Some(definition) => definition,
      | None => self.resolve_dispatcher(DEFAULT_DISPATCHER_ID)?,
    };
    let limits = self.limits_of(named.flatten(), runs_on, mailbox)?;
    Ok((limits.capacity, limits.stash_capacity))
  }

  /// Returns the limits of the mailbox of one actor from the definitions its
  /// dispatcher was resolved to: `named` is the one of the dispatcher its recipe
  /// names, and `runs_on` the one of the dispatcher it runs on, which is the
  /// default dispatcher for a recipe that names none.
  ///
  /// The rules are those of [`resolve_capacities`](Self::resolve_capacities) and
  /// [`resolve_push_timeout`](Self::resolve_push_timeout).
  pub(crate) fn limits_of(
    &self,
    named: Option<MailboxDefinition>,
    runs_on: Option<MailboxDefinition>,
    mailbox: Option<&str>,
  ) -> Result<MailboxLimits, DispatchResolutionError> {
    let capacity_of = |definition: Option<MailboxDefinition>| definition.and_then(|section| section.mailbox_capacity);
    let stash_of = |definition: Option<MailboxDefinition>| definition.and_then(|section| section.stash_capacity);
    let timeout_of = |definition: Option<MailboxDefinition>| definition.and_then(|section| section.push_timeout);
    let default_mailbox = self.resolve_mailbox(DEFAULT_MAILBOX_ID)?;
    let explicit = mailbox.filter(|name| !name.is_empty());
    let own = match explicit {
      | None | Some(DEFAULT_MAILBOX_ID) => None,
      | Some(name) => self.resolve_mailbox(name)?,
    };
    let (capacity, push_timeout) = match explicit {
      | None => (capacity_of(named).or(capacity_of(default_mailbox)), timeout_of(named)),
      | Some(DEFAULT_MAILBOX_ID) => (capacity_of(default_mailbox), None),
      | Some(_) => (capacity_of(own), timeout_of(own)),
    };
    let stash_capacity = stash_of(own).or(stash_of(runs_on)).or(stash_of(default_mailbox));
    let is_bounded_capacity = explicit.is_some_and(|name| Self::bounded_capacity(name).is_some());
    Ok(MailboxLimits {
      capacity: capacity.unwrap_or(CapacityLimit::Unlimited),
      stash_capacity: stash_capacity.unwrap_or(CapacityLimit::Unlimited),
      push_timeout: PushTimeout::resolve(push_timeout, timeout_of(default_mailbox), is_bounded_capacity),
    })
  }

  /// Resolves the effective [`PushTimeout`] for one actor spawned with the
  /// given dispatcher and mailbox names.
  ///
  /// Follows `Mailboxes.lookupConfigurator` (`Mailboxes.scala:220-226`) and
  /// `reference.conf:689-694`: `bounded-capacity:N` is always
  /// [`PushTimeout::Immediate`]; otherwise an explicit mailbox or named
  /// dispatcher setting wins, falling back to `default-mailbox` and finally
  /// [`PushTimeout::DEFAULT`] (`10s`).
  ///
  /// # Errors
  ///
  /// Returns [`DispatchResolutionError`] when the dispatcher's alias chain is
  /// broken.
  pub fn resolve_push_timeout(
    &self,
    dispatcher: Option<&str>,
    mailbox: Option<&str>,
  ) -> Result<PushTimeout, DispatchResolutionError> {
    let named = match (mailbox.filter(|name| !name.is_empty()), dispatcher) {
      | (None, Some(name)) => self.resolve_dispatcher(name)?,
      | _ => None,
    };
    Ok(self.limits_of(named, None, mailbox)?.push_timeout)
  }
}

impl Setup for DispatchSettings {}
