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

//! The table of dispatcher definitions a system verifies against.

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::time::Duration;

use fraktor_actor_domain::dispatch::{
  ApplicationClaim, DefaultDispatcherPolicy, DispatcherRef, InterceptorTarget, ModuleDispatcherPolicy,
};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  DispatcherExecutorFactory,
};

use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::deploy::classify_dispatcher_ref;
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::setup::Setup;
use crate::kernel::dispatch::calling_thread::CallerInterceptor;
use crate::kernel::dispatch::pool::DispatcherExecutorRegistration;
use crate::kernel::dispatch::DispatcherConfig;
use crate::kernel::dispatch::DispatcherKind;
use crate::kernel::dispatch::MessageDispatcherInterceptor;
use crate::kernel::dispatch::Throughput;
use crate::kernel::dispatch::ThroughputDeadline;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "dispatchers_test.rs"]
mod tests;

/// The `shutdown-timeout` of Pekko's `default-dispatcher`
/// (`reference.conf:617-618`), which every dispatcher inherits unless its
/// own configuration sets one.
pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

/// The id of the dispatcher Pekko uses when none is named.
///
/// Mirrors `Dispatchers.DefaultDispatcherId`.
pub const DEFAULT_DISPATCHER_ID: &str = "pekko.actor.default-dispatcher";

/// The id of Pekko's built-in internal dispatcher (`Dispatchers.scala:77`,
/// `reference.conf:643-653`).
pub const INTERNAL_DISPATCHER_ID: &str = "pekko.actor.internal-dispatcher";

/// The id of Pekko's built-in default blocking I/O dispatcher
/// (`Dispatchers.scala:71`, `reference.conf:655-676`).
pub const DEFAULT_BLOCKING_IO_DISPATCHER_ID: &str = "pekko.actor.default-blocking-io-dispatcher";

/// The table of dispatcher ids a system knows, with the default id.
///
/// Mirrors `org.apache.pekko.dispatch.Dispatchers`: the lookup side
/// only. Registering a definition makes its id known; the default id
/// is always known. The table travels into a system through
/// [`ActorSystemSetup`](crate::kernel::actor::setup::ActorSystemSetup), as a
/// `Setup`, and stage 5 of #234 extends this same type with aliases
/// and execution instead of replacing it.
///
/// A dispatcher that a
/// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings) defines also
/// counts as configured for verification, because the ported tests define their dispatchers that
/// way; its kind reads as not balancing, as only this table records kinds.
///
/// The table that a system is created with takes in the dispatchers of its other setups
/// ([`Setup::default_dispatchers`]). What it defines itself goes ahead of them, and so do the
/// executor settings in the application's `DispatchSettings`.
///
/// Each executor factory and each interceptor is dropped by itself, also when another one takes its place,
/// and a panic of its `Drop` stays inside. Pekko leaves them to the garbage collector.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Dispatchers {
  configs: Vec<DispatcherConfig>,
  default_id: String,
  /// The ids whose kind was never given: only the settings of their executor were.
  implied_kinds: Vec<String>,
  executors: Vec<DispatcherExecutorRegistration>,
  executor_settings: Vec<(String, ExecutorSettings)>,
  /// The executor settings that modules bring along. They stay apart from those of this table, as
  /// the application's `DispatchSettings` and deployment go ahead of them too.
  module_executor_settings: Vec<(String, ExecutorSettings)>,
  shutdown_timeouts: Vec<(String, Duration)>,
  /// The `mailbox` of each dispatcher that a balancing pool registered with one.
  balancing_mailboxes: Vec<(String, String)>,
  caller_interceptors: Vec<CallerInterceptor>,
  /// The ids given an interceptor that neither are calling-thread dispatchers
  /// nor have a thread pool executor to attach it to, which the system refuses
  /// at startup.
  unintercepted: Vec<String>,
}

impl Dispatchers {
  /// Creates a table holding `configs` plus the default dispatcher.
  pub fn new(configs: Vec<DispatcherConfig>) -> Self {
    Self {
      configs,
      default_id: DEFAULT_DISPATCHER_ID.to_string(),
      implied_kinds: Vec::new(),
      executors: Vec::new(),
      executor_settings: Vec::new(),
      module_executor_settings: Vec::new(),
      shutdown_timeouts: Vec::new(),
      balancing_mailboxes: Vec::new(),
      caller_interceptors: Vec::new(),
      unintercepted: Vec::new(),
    }
  }

  /// Registers how a system makes the executor of the dispatcher `id`, a
  /// pool its mailboxes run on, taking at most `throughput` messages per
  /// run. Work creates the executor on demand, with its threads
  /// named `<system name>-<id>`.
  ///
  /// Mirrors `Dispatchers.registerConfigurator`. A system whose dispatchers
  /// have executors needs `DispatcherPrerequisites` in its setup.
  ///
  /// A run has a deadline too when
  /// [`with_executor_settings`](Self::with_executor_settings) gives `id`, or
  /// the default dispatcher, a `throughput_deadline_time`.
  ///
  /// # Panics
  ///
  /// Panics when `id` is empty: an actor that names the empty id runs on the
  /// default dispatcher, so the registration could never be selected.
  #[must_use]
  pub fn with_executor(self, id: &str, factory: Arc<dyn DispatcherExecutorFactory>, throughput: Throughput) -> Self {
    self.with_registration(DispatcherExecutorRegistration::new(id.to_string(), factory, throughput, false))
  }

  /// Registers the dispatcher `id` as a pinned dispatcher: each of its
  /// actors runs on an executor of its own, which `factory` makes with one
  /// thread, and a run takes every message it finds.
  ///
  /// Mirrors Pekko's `PinnedDispatcherConfigurator` (`Dispatchers.scala:270`),
  /// which accepts any dispatcher id including `default-dispatcher`, with
  /// throughput `Int.MaxValue`.
  ///
  /// The thread follows [`with_executor_settings`](Self::with_executor_settings), but for the
  /// pool sizes, when `factory` makes a thread pool of them. Otherwise it stays while it is
  /// idle, and the first lookup of `id` publishes a warning (`Dispatchers.scala:383-393`).
  /// The dispatcher makes its thread with the first run and shuts it down
  /// `shutdown-timeout` after its actor has stopped.
  ///
  /// # Panics
  ///
  /// Panics when `id` is empty, as [`with_executor`](Self::with_executor) does.
  #[must_use]
  pub fn with_pinned(self, id: &str, factory: Arc<dyn DispatcherExecutorFactory>) -> Self {
    let throughput = Throughput::new(u32::MAX);
    self.with_registration(DispatcherExecutorRegistration::new(id.to_string(), factory, throughput, true))
  }

  /// Makes the dispatcher `id` report to `interceptor` what it does for its
  /// actors: which attach and detach, the messages it takes for them, the
  /// suspends and resumes of their mailboxes, and its shutdowns.
  ///
  /// Plays the part of a `MessageDispatcherConfigurator` that makes a
  /// `Dispatcher` with overridden hooks, as `ActorModelSpec`'s
  /// `MessageDispatcherInterceptorConfigurator` does, or a
  /// `CallingThreadDispatcher`, as `CallingThreadDispatcherModelSpec`'s does.
  /// Registering the executor of `id` again drops the interceptor.
  ///
  /// The table must know `id` first: with its executor, from
  /// [`with_executor`](Self::with_executor), or as a
  /// [`DispatcherKind::CallingThread`] in [`new`](Self::new). A calling-thread
  /// dispatcher has no executor to end, and it reports each shutdown all the
  /// same. A system whose setup gives an interceptor to any other dispatcher, a
  /// pinned one included, fails to start with a [`ConfigurationError`].
  #[must_use]
  pub fn with_interceptor(mut self, id: &str, interceptor: Arc<dyn MessageDispatcherInterceptor>) -> Self {
    let kind = self.kind_of(id).map(DispatcherKind::to_tag);
    let registration = self.executors.iter_mut().find(|executor| executor.id == id);
    match InterceptorTarget::select(kind, registration.map(|executor| (executor.pinned, &mut executor.interceptor))) {
      | InterceptorTarget::Shared(slot) => *slot = DropOneByOne(Some(interceptor)),
      | InterceptorTarget::CallingThread => {
        self.caller_interceptors.retain(|existing| existing.id != id);
        self.caller_interceptors.push(CallerInterceptor::new(id.to_string(), interceptor));
      },
      | InterceptorTarget::Refused => {
        drop(DropOneByOne(Some(interceptor)));
        self.unintercepted.push(id.to_string());
      },
    }
    self
  }

  /// Returns the calling-thread dispatchers without an executor of their own,
  /// each with its interceptor.
  pub(crate) fn calling_thread_dispatchers(
    &self,
  ) -> impl Iterator<Item = (&str, Option<Arc<dyn MessageDispatcherInterceptor>>)> {
    let ids = self.configs.iter().map(|config| config.id.as_str()).filter(|id| {
      let kind = self.kind_of(id).map(DispatcherKind::to_tag);
      let registration = self.executors.iter().find(|executor| executor.id == *id);
      matches!(
        InterceptorTarget::select(kind, registration.map(|executor| (executor.pinned, &executor.interceptor))),
        InterceptorTarget::CallingThread
      )
    });
    ids.map(|id| (id, self.interceptor_of(id)))
  }

  /// Returns what the dispatcher `id` reports to, when anything.
  pub(crate) fn interceptor_of(&self, id: &str) -> Option<Arc<dyn MessageDispatcherInterceptor>> {
    let registered = self.executors.iter().find(|registration| registration.id == id);
    let caller = || self.caller_interceptors.iter().find(|existing| existing.id == id);
    registered
      .and_then(|own| own.interceptor.as_ref().cloned())
      .or_else(|| caller().map(|own| Arc::clone(own.interceptor())))
  }

  pub(crate) fn validate_interceptors(&self) -> Result<(), ConfigurationError> {
    match self.unintercepted.first() {
      | Some(id) => Err(ConfigurationError::new(format!(
        "Dispatcher [{id}] has no thread pool executor registered before its interceptor"
      ))),
      | None => Ok(()),
    }
  }

  fn with_registration(mut self, registration: DispatcherExecutorRegistration) -> Self {
    assert!(!registration.id.is_empty(), "a dispatcher's executor needs a non-empty dispatcher id");
    let is_default = registration.id == self.default_id;
    self.implied_kinds.retain(|id| *id != registration.id);
    match self.configs.iter_mut().find(|config| config.id == registration.id) {
      | Some(config) => {
        let next =
          DefaultDispatcherPolicy::kind_after_registration(is_default, Some(config.kind.to_tag()), registration.pinned);
        config.kind = DispatcherKind::from_tag(next);
      },
      | None => {
        let kind = DispatcherKind::from_tag(DefaultDispatcherPolicy::kind_after_registration(
          is_default,
          None,
          registration.pinned,
        ));
        self.configs.push(DispatcherConfig { id: registration.id.clone(), kind });
      },
    }
    self.caller_interceptors.retain(|existing| existing.id != registration.id);
    self.executors.retain(|existing| existing.id != registration.id);
    self.executors.push(registration);
    self
  }

  /// Sets the executor kind, the settings of the executor, and `throughput` for
  /// the config-only dispatcher `id` (`Dispatchers.scala:218-232`).
  ///
  /// When `id` has no explicit executor registered via
  /// [`with_executor`](Self::with_executor), the inherited fallback pool
  /// merges these settings ahead of `default-dispatcher`. A dispatcher with a
  /// registered executor takes `throughput_deadline_time` from them. Ensures `id` is
  /// known in this table (preserving its [`DispatcherKind`] if already
  /// listed in [`Dispatchers::new`]).
  ///
  /// # Panics
  ///
  /// Panics when `id` is empty.
  #[must_use]
  pub fn with_executor_settings(mut self, id: &str, settings: ExecutorSettings) -> Self {
    assert!(!id.is_empty(), "a dispatcher's executor settings need a non-empty dispatcher id");
    if !self.configs.iter().any(|config| config.id == id) {
      let kind = if id == self.default_id { DispatcherKind::Default } else { DispatcherKind::ForkJoin };
      self.configs.push(DispatcherConfig { id: id.to_string(), kind });
      self.implied_kinds.push(id.to_string());
    }
    self.executor_settings.retain(|(existing, _)| existing != id);
    self.executor_settings.push((id.to_string(), settings));
    self
  }

  /// Returns the [`ExecutorSettings`] that `table` gives `id`, when present.
  fn settings_in(table: &[(String, ExecutorSettings)], id: &str) -> Option<ExecutorSettings> {
    table.iter().find(|(existing, _)| existing == id).map(|(_, settings)| *settings)
  }

  /// Returns built-in `reference.conf:641-676` executor defaults for
  /// `internal-dispatcher` and `default-blocking-io-dispatcher`.
  fn builtin_executor_settings(terminal: &str) -> Option<ExecutorSettings> {
    match classify_dispatcher_ref(Some(terminal)) {
      | DispatcherRef::Internal => Some(
        ExecutorSettings::empty()
          .with_executor(ExecutorKind::ForkJoin)
          .with_parallelism_min(4)
          .with_parallelism_factor(1.0)
          .with_parallelism_max(64),
      ),
      | DispatcherRef::BlockingIo => {
        let threads = FixedPoolSize::Threads(16);
        Some(ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool).with_fixed_pool_size(threads))
      },
      | _ => None,
    }
  }

  /// Returns the settings given to `terminal` and those given to the default
  /// dispatcher, which `terminal` falls back to (`Dispatchers.scala:218-232`).
  ///
  /// `extra` returns what the application gives a dispatcher outside this table. Like the
  /// settings of this table, it goes ahead of the `reference.conf` of a module
  /// (`ActorSystem.scala:855-860`).
  fn own_and_default_settings(
    &self,
    terminal: &str,
    resolved_default: &str,
    extra: impl Fn(&str) -> Option<ExecutorSettings>,
  ) -> (Option<ExecutorSettings>, Option<ExecutorSettings>) {
    let own_of = |id: &str| {
      [Self::settings_in(&self.executor_settings, id), extra(id), Self::settings_in(&self.module_executor_settings, id)]
        .into_iter()
        .flatten()
        .reduce(ExecutorSettings::with_fallback)
    };
    let own = own_of(terminal);
    let cfg_def = self.default_id.as_str();
    let def_own = [
      (terminal != resolved_default).then(|| own_of(resolved_default)).flatten(),
      (terminal != cfg_def && cfg_def != resolved_default).then(|| own_of(cfg_def)).flatten(),
    ]
    .into_iter()
    .flatten()
    .reduce(ExecutorSettings::with_fallback);
    (own, def_own)
  }

  /// Resolves `attempt-teamwork` of the balancing dispatcher `terminal`: its
  /// own, the default dispatcher's, or on (`reference.conf:627-630`).
  pub(crate) fn resolve_attempt_teamwork(
    &self,
    terminal: &str,
    resolved_default: &str,
    extra: impl Fn(&str) -> Option<ExecutorSettings>,
  ) -> bool {
    let (own, default) = self.own_and_default_settings(terminal, resolved_default, extra);
    [own, default].into_iter().flatten().find_map(|settings| settings.attempt_teamwork).unwrap_or(true)
  }

  /// Resolves `throughput-deadline-time` of the dispatcher `terminal`: its own,
  /// or the default dispatcher's. A time of zero is a setting like any other, so
  /// a dispatcher turns the deadline of the default dispatcher off with it
  /// (`Dispatchers.scala:218-232`, `AbstractDispatcher.scala:372`).
  pub(crate) fn resolve_throughput_deadline(
    &self,
    terminal: &str,
    resolved_default: &str,
    extra: impl Fn(&str) -> Option<ExecutorSettings>,
  ) -> Option<ThroughputDeadline> {
    let (own, default) = self.own_and_default_settings(terminal, resolved_default, extra);
    let time_of = |settings: Option<ExecutorSettings>| settings.and_then(|s| s.throughput_deadline_time);
    ThroughputDeadline::resolve(time_of(own), time_of(default))
  }

  /// Resolves fallback throughput and optional executor settings for
  /// `terminal` ahead of built-in and default-dispatcher settings.
  pub(crate) fn resolve_fallback_settings(
    &self,
    terminal: &str,
    resolved_default: &str,
    builtin_throughput: Option<Throughput>,
    default_registered: Option<u32>,
    manual_throughput: u32,
    extra: impl Fn(&str) -> Option<ExecutorSettings>,
  ) -> (Throughput, Option<ExecutorSettings>) {
    let (own, def_own) = self.own_and_default_settings(terminal, resolved_default, extra);
    let throughput = Throughput::new(DefaultDispatcherPolicy::resolve_fallback_throughput(
      own.and_then(|s| s.throughput),
      builtin_throughput.map(Throughput::messages),
      def_own.and_then(|s| s.throughput),
      default_registered,
      manual_throughput,
    ));
    let has_override =
      own.is_some_and(|s| s.has_executor_overrides()) || def_own.is_some_and(|s| s.has_executor_overrides());
    let settings = has_override
      .then(|| Self::merged_settings(terminal, own, def_own))
      .filter(ExecutorSettings::has_executor_overrides);
    (throughput, settings)
  }

  /// Returns the section of `terminal` on top of its built-in one and the one of the
  /// default dispatcher (`Dispatchers.scala:218-232`).
  fn merged_settings(
    terminal: &str,
    own: Option<ExecutorSettings>,
    default: Option<ExecutorSettings>,
  ) -> ExecutorSettings {
    [own, Self::builtin_executor_settings(terminal), default]
      .into_iter()
      .flatten()
      .reduce(ExecutorSettings::with_fallback)
      .unwrap_or_default()
  }

  /// Resolves the executor settings of `terminal`, whose fallback is the default
  /// dispatcher.
  pub(crate) fn resolve_executor_settings(
    &self,
    terminal: &str,
    resolved_default: &str,
    extra: impl Fn(&str) -> Option<ExecutorSettings>,
  ) -> ExecutorSettings {
    let (own, default) = self.own_and_default_settings(terminal, resolved_default, extra);
    Self::merged_settings(terminal, own, default)
  }

  /// Dynamically registers a balancing dispatcher if `id` is not already
  /// known, optionally storing its [`ExecutorSettings`] and the name of the
  /// mailbox its team shares (`Balancing.scala:126-141`).
  pub(crate) fn register_balancing_dispatcher(
    &mut self,
    id: String,
    settings: Option<ExecutorSettings>,
    mailbox: Option<String>,
  ) {
    if self.has_dispatcher(&id) {
      return;
    }
    self.configs.push(DispatcherConfig { id: id.clone(), kind: DispatcherKind::Balancing });
    if let Some(settings) = settings {
      self.executor_settings.retain(|(existing, _)| existing != &id);
      self.executor_settings.push((id.clone(), settings));
    }
    if let Some(mailbox) = mailbox {
      self.balancing_mailboxes.push((id, mailbox));
    }
  }

  /// Returns the `mailbox` that the pool of the balancing dispatcher `id` was
  /// deployed with.
  pub(crate) fn balancing_mailbox(&self, id: &str) -> Option<&str> {
    self.balancing_mailboxes.iter().find(|(existing, _)| existing == id).map(|(_, mailbox)| mailbox.as_str())
  }

  /// Sets how long the thread pool dispatcher `id` waits without actors or tasks before
  /// it shuts its executor down. The executor is made again when work comes
  /// back.
  ///
  /// Mirrors a dispatcher's `shutdown-timeout` (`reference.conf:617-618`,
  /// `Dispatcher.shutdownTimeout`). A dispatcher without one waits as long
  /// as the default dispatcher, whose own default is
  /// [`DEFAULT_SHUTDOWN_TIMEOUT`], as every dispatcher's configuration falls
  /// back to `pekko.actor.default-dispatcher`.
  /// At startup, the system rejects a timeout outside the range of the default
  /// scheduler. A scheduler from a `SchedulerSetup` judges the timeout itself.
  #[must_use]
  pub fn with_shutdown_timeout(mut self, id: &str, timeout: Duration) -> Self {
    self.shutdown_timeouts.retain(|(existing, _)| existing != id);
    self.shutdown_timeouts.push((id.to_string(), timeout));
    self
  }

  pub(crate) fn validate_shutdown_timeouts(&self, tick_duration: Duration) -> Result<(), ConfigurationError> {
    self.shutdown_timeouts.iter().try_for_each(|(id, timeout)| {
      check_max_delay(tick_duration, *timeout)
        .map_err(|error| ConfigurationError::new(format!("Dispatcher [{id}] has an invalid shutdown-timeout: {error}")))
    })
  }

  /// Returns the `shutdown-timeout` of the dispatcher `id`.
  pub(crate) fn shutdown_timeout_of(&self, id: &str) -> Duration {
    let configured = |wanted: &str| {
      self.shutdown_timeouts.iter().find(|(existing, _)| existing == wanted).map(|(_, timeout)| *timeout)
    };
    configured(id).or_else(|| configured(&self.default_id)).unwrap_or(DEFAULT_SHUTDOWN_TIMEOUT)
  }

  /// Returns how the system makes the executor of each dispatcher that has
  /// one.
  pub(crate) fn executor_registrations(&self) -> &[DispatcherExecutorRegistration] {
    &self.executors
  }

  /// Returns the table whose executors are made by what `change` makes of each
  /// factory.
  pub(crate) fn map_factories(
    mut self,
    change: impl Fn(Arc<dyn DispatcherExecutorFactory>) -> Arc<dyn DispatcherExecutorFactory>,
  ) -> Self {
    for registration in &mut self.executors {
      registration.set_factory(change(Arc::clone(registration.factory())));
    }
    self
  }

  /// Returns the table with only the default dispatcher.
  pub fn with_defaults() -> Self {
    Self::new(Vec::new())
  }

  /// Adds `config` to this table when no explicit definition for `config.id`
  /// is already present, preserving caller-supplied definitions and executor
  /// registrations.
  #[must_use]
  pub fn with_config_if_absent(mut self, config: DispatcherConfig) -> Self {
    if !self.configs.iter().any(|existing| existing.id == config.id) {
      self.configs.push(config);
    }
    self
  }

  /// Fills this table up with `defaults`, where every definition of this table
  /// goes ahead.
  ///
  /// Mirrors how an application's configuration falls back to the
  /// `reference.conf` of a module (`ActorSystem.scala:857`): setting by setting,
  /// so a dispatcher that only names a new parallelism here keeps the kind that
  /// `defaults` gives it. A dispatcher with an executor registered here takes
  /// nothing but a shutdown timeout, and one that is only configured here keeps
  /// the executor that `defaults` registers, as `registerConfigurator` goes before
  /// the configuration and its first call counts (`Dispatchers.scala:159-196, 212-213`).
  /// [`ModuleDispatcherPolicy`] decides which side goes ahead.
  #[must_use]
  pub(crate) fn with_fallback(mut self, defaults: &Self) -> Self {
    self.fall_back_to_executor_settings(defaults);
    self.fall_back_to_shutdown_timeouts(defaults);
    let refused: Vec<String> =
      defaults.unintercepted.iter().filter(|id| self.keeps_module_executor(id)).cloned().collect();
    self.unintercepted.extend(refused);
    let interceptors: Vec<CallerInterceptor> =
      defaults.caller_interceptors.iter().filter(|module| self.takes_interceptor_of(module)).cloned().collect();
    // The definitions come last: they bring executors that this table did not register itself.
    self.fall_back_to_definitions(defaults);
    for own in interceptors {
      self = self.with_interceptor(&own.id, Arc::clone(own.interceptor()));
    }
    self
  }

  fn takes_interceptor_of(&self, module: &CallerInterceptor) -> bool {
    let has_interceptor = self.caller_interceptors.iter().any(|own| own.id == module.id);
    ModuleDispatcherPolicy::takes_module_interceptor(self.claim_of(&module.id), has_interceptor)
  }

  /// Returns what this table says about the kind of the dispatcher `id`.
  fn claim_of(&self, id: &str) -> ApplicationClaim {
    let is_registered = self.executors.iter().any(|executor| executor.id == id);
    match self.configs.iter().find(|config| config.id == id).map(|config| config.kind.to_tag()) {
      | Some(kind) if is_registered => ApplicationClaim::Registered(kind),
      | Some(kind) if !self.implied_kinds.iter().any(|implied| implied == id) => ApplicationClaim::Named(kind),
      | _ => ApplicationClaim::Unnamed,
    }
  }

  fn keeps_module_executor(&self, id: &str) -> bool {
    ModuleDispatcherPolicy::keeps_module_executor(self.claim_of(id))
  }

  /// Takes the dispatchers of `defaults` that this table lacks, the kinds of
  /// those whose kind was never given here, and the executors of those that have
  /// none registered here.
  fn fall_back_to_definitions(&mut self, defaults: &Self) {
    for config in &defaults.configs {
      let id = config.id.as_str();
      let claim = self.claim_of(id);
      let registration = defaults.executors.iter().find(|executor| executor.id == id);
      let kind = DispatcherKind::from_tag(ModuleDispatcherPolicy::merged_kind(
        id == self.default_id,
        claim,
        config.kind.to_tag(),
        registration.map(|registration| registration.pinned),
      ));
      match self.configs.iter_mut().find(|own| own.id == id) {
        | Some(own) => own.kind = kind,
        | None => self.configs.push(DispatcherConfig { id: id.to_string(), kind }),
      }
      let is_module_open = defaults.implied_kinds.iter().any(|implied| implied == id);
      self.implied_kinds.retain(|implied| implied != id);
      if ModuleDispatcherPolicy::is_kind_open(claim, is_module_open) {
        self.implied_kinds.push(id.to_string());
      }
      if ModuleDispatcherPolicy::keeps_module_executor(claim) {
        self.executors.extend(registration.cloned());
      }
    }
  }

  /// Takes the executor settings of `defaults` as those of a module, behind the modules that this
  /// table already has, except for dispatchers with an executor registered here.
  fn fall_back_to_executor_settings(&mut self, defaults: &Self) {
    for (id, settings) in defaults.executor_settings.iter().chain(&defaults.module_executor_settings) {
      if !self.keeps_module_executor(id) {
        continue;
      }
      match self.module_executor_settings.iter_mut().find(|(first, _)| first == id) {
        | Some((_, first)) => *first = first.with_fallback(*settings),
        | None => self.module_executor_settings.push((id.clone(), *settings)),
      }
    }
  }

  /// Takes the shutdown timeouts of `defaults` that this table does not give.
  fn fall_back_to_shutdown_timeouts(&mut self, defaults: &Self) {
    for (id, timeout) in &defaults.shutdown_timeouts {
      let own = self.shutdown_timeouts.iter().find(|(own, _)| own == id).map(|(_, own)| *own);
      if let Some(first) = ModuleDispatcherPolicy::first_given(own, Some(*timeout)) {
        self.shutdown_timeouts.retain(|(own, _)| own != id);
        self.shutdown_timeouts.push((id.clone(), first));
      }
    }
  }

  /// Returns whether `id` names a dispatcher in this table or one of Pekko's
  /// built-in dispatchers (`default-dispatcher`, `internal-dispatcher`,
  /// `default-blocking-io-dispatcher`).
  ///
  /// Mirrors `Dispatchers.hasDispatcher`.
  pub fn has_dispatcher(&self, id: &str) -> bool {
    id == self.default_id
      || id == INTERNAL_DISPATCHER_ID
      || id == DEFAULT_BLOCKING_IO_DISPATCHER_ID
      || self.configs.iter().any(|config| config.id == id)
  }

  /// Returns the kind of the dispatcher `id` names, when known.
  pub fn kind_of(&self, id: &str) -> Option<DispatcherKind> {
    let configured = self.configs.iter().find(|config| config.id == id).map(|config| config.kind.to_tag());
    let is_builtin_non_default = id == INTERNAL_DISPATCHER_ID || id == DEFAULT_BLOCKING_IO_DISPATCHER_ID;
    DefaultDispatcherPolicy::resolve_kind(id == self.default_id, is_builtin_non_default, configured)
      .map(DispatcherKind::from_tag)
  }

  /// Returns the id of the default dispatcher.
  pub fn default_id(&self) -> &str {
    &self.default_id
  }
}

impl Default for Dispatchers {
  fn default() -> Self {
    Self::with_defaults()
  }
}

impl Setup for Dispatchers {}
