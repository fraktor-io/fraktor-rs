// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The strategy a parent applies to its children.

use core::time::Duration;

use fraktor_actor_domain::supervision::{RetryLimit, SupervisionDirective, SupervisionPolicy};

use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::supervision::{Directive, FailureCause, FailureKind, RestartLimit, RestartWindow, SupervisionContext},
  actor::ActorContext,
  sync::Arc,
};

#[cfg(test)]
#[path = "supervisor_strategy_test.rs"]
mod tests;

use alloc::boxed::Box;
use core::fmt;

/// Decides the directive for a failing child with kernel supervision facts.
type ContextDecider = dyn Fn(SupervisionContext, &ActorRef, &FailureCause) -> Directive + Send + Sync;

/// Stateless decider that also returns an optional failure cause to record for
/// a watched child on the supervising cell.
type RecordingContextDecider = fn(SupervisionContext, &ActorRef, &FailureCause) -> (Directive, Option<FailureCause>);

/// Notified once a child of the strategy's owner has terminated.
///
/// Mirrors `SupervisorStrategy.handleChildTerminated(context, child,
/// children)`. The port lends the owner's context so the hook can start a
/// replacement child, as the Pekko hook does.
pub type ChildTerminated = dyn Fn(&mut ActorContext<'_>, &ActorRef, &[ActorRef]) + Send + Sync;

/// Predicate deciding whether a supervision failure should be logged by the
/// parent strategy.
type LogFilter = dyn Fn(&FailureCause) -> bool + Send + Sync;

/// Restarts the exception kinds represented by this port.
///
/// Mirrors `SupervisorStrategy.makeDecider(List(classOf[Exception]))`:
/// initialization and killed exceptions also inherit from `Exception`, so
/// they request a restart just like message-handling exceptions, and a
/// failure that is not an `Exception` escalates. The all-for-one policy then
/// checks every sibling's restart permission.
fn restart_on_exception(_child: &ActorRef, cause: &FailureCause) -> Directive {
  match cause.kind() {
    | FailureKind::NonException => Directive::Escalate,
    | _ => Directive::Restart,
  }
}

/// Converts a pure domain [`SupervisionDirective`] into [`Directive`].
const fn from_domain_directive(directive: SupervisionDirective) -> Directive {
  match directive {
    | SupervisionDirective::Resume => Directive::Resume,
    | SupervisionDirective::Restart => Directive::Restart,
    | SupervisionDirective::Stop => Directive::Stop,
    | SupervisionDirective::Escalate => Directive::Escalate,
  }
}

/// Maps a failure kind to the directive of Pekko's `defaultDecider`.
fn default_directive(failure: FailureKind) -> Directive {
  from_domain_directive(SupervisionPolicy::default_directive(failure.to_domain()))
}

/// How a parent handles a child that fails.
///
/// Mirrors `org.apache.pekko.actor.SupervisorStrategy` for the strategies that
/// the ported tests need:
///
/// - `default_strategy`, which restarts every failed child without a limit but stops it when the
///   failure is an initialization failure, a `Kill`, an unhandled `Terminated`, or a failed
///   restart, as the default decider does for `ActorInitializationException`,
///   `ActorKilledException`, and `DeathPactException`, and `stopping_strategy`, which
///   stops it, as the test probe uses them;
/// - `one_for_one`, which restarts a failed child until its retry count runs out and then stops it;
/// - `one_for_one_restarting_initialization_failures`, which applies the same count to a child that
///   fails while it is being started.
///
/// A strategy may also carry a `Decider` and a `ChildTerminated` hook,
/// which a parent installs to choose per failure and to react to a terminated
/// child. The deciders of Pekko that choose per exception, and the escalate
/// directive, belong to later goals.
///
/// A stored strategy stays cheap to clone because a recipe hands it to the
/// executor each time it creates an actor. Clones share ownership of the
/// installed closures through `Arc`. Dropping the last strategy releases the
/// closures and their captures; captured data with other owners follows those
/// owners' lifetimes too.
///
/// The retry count follows `FaultHandling.requestRestartPermission`: every
/// request adds one and the restart is allowed while the count does not exceed
/// the maximum, so a limit of three allows three restarts and stops the fourth
/// failure. A [`Directive::Resume`] asks for no permission and consumes no
/// count, so a resumed failure does not use up a restart.
#[derive(Clone)]
pub struct SupervisorStrategy {
  policy: Policy,
  decider: Option<Arc<ContextDecider>>,
  decider_custom: bool,
  child_terminated: Option<Arc<ChildTerminated>>,
  logging_enabled: bool,
  log_filter: Option<Arc<LogFilter>>,
}

/// The internal decision rule of a [`SupervisorStrategy`].
#[derive(Clone, Copy)]
enum Policy {
  /// Restart every failure except an initialization failure or a `Kill`, which
  /// it stops, as `SupervisorStrategy.defaultStrategy` with Pekko's default
  /// decider does.
  RestartAlways,
  /// Stop every failure that is an `Exception`, and escalate any other, as
  /// `SupervisorStrategy.stoppingStrategy` does.
  StopAlways,
  /// Stateless stopping policy carrying a function-pointer recording decider
  /// and log filter inline inside `Policy`'s existing union footprint (zero
  /// heap allocations and zero size growth on `SupervisorStrategy`).
  StopWithFn { decider: RecordingContextDecider, log_filter: fn(&FailureCause) -> bool },
  /// Restart a failure until `max_retries` requests are used, and stop when
  /// they run out.
  ///
  /// `restart_initialization_failures` decides whether a child that fails
  /// while it is being started is restarted, which is what the default
  /// decider's mapping of `ActorInitializationException` to `Stop` otherwise
  /// prevents.
  OneForOne {
    /// The number of restart requests that are allowed.
    max_retries: RestartLimit,
    /// The time range the restart requests are counted in.
    window: RestartWindow,
    /// Whether a failure during startup is restarted instead of stopped.
    restart_initialization_failures: bool,
  },
  /// Restart all the direct children of a parent, or stop them all.
  ///
  /// Mirrors `AllForOneStrategy`: the failed child's failure is treated as one
  /// unit, and every direct sibling restarts when all of them may still
  /// restart within the retry count and the time window, or every one stops
  /// when any of them may not. `max_retries` is the number of restart requests
  /// each child may make, and `window` is the optional time range they are
  /// counted in.
  AllForOne {
    /// The number of restart requests that are allowed per child.
    max_retries: RestartLimit,
    /// The time range the restart requests are counted in, if any.
    window: RestartWindow,
  },
}

impl SupervisorStrategy {
  /// Decides a failure according to Pekko's `SupervisorStrategy.defaultDecider`.
  ///
  /// Stops on [`FailureKind::Initialization`], [`FailureKind::Killed`],
  /// [`FailureKind::DeathPact`], and [`FailureKind::PostRestart`], restarts
  /// on [`FailureKind::MessageHandling`], and escalates
  /// [`FailureKind::NonException`].
  pub fn default_decider(_child: &ActorRef, cause: &FailureCause) -> Directive {
    default_directive(cause.kind())
  }

  /// Returns the strategy that restarts a failed child, corresponding to
  /// `SupervisorStrategy.defaultStrategy`.
  pub fn default_strategy() -> Self {
    Self {
      policy: Policy::RestartAlways,
      decider: None,
      decider_custom: false,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns whether this is [`default_strategy`](Self::default_strategy) as
  /// it comes: no decider, no hook and no change to the log.
  pub(crate) fn is_default(&self) -> bool {
    let Self { policy, decider, decider_custom, child_terminated, logging_enabled, log_filter } = self;
    matches!(policy, Policy::RestartAlways)
      && decider.is_none()
      && !decider_custom
      && child_terminated.is_none()
      && *logging_enabled
      && log_filter.is_none()
  }

  /// Returns the strategy that stops a failed child, corresponding to
  /// `SupervisorStrategy.stoppingStrategy`.
  ///
  /// `TestProbe.childActorOf(props)` uses it, as Pekko does.
  pub fn stopping_strategy() -> Self {
    Self {
      policy: Policy::StopAlways,
      decider: None,
      decider_custom: false,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns a stopping strategy backed by stateless function pointers for
  /// child-failure recording and log filtering, performing zero heap
  /// allocations and adding zero bytes to `SupervisorStrategy`.
  #[doc(hidden)]
  pub const fn stopping_strategy_with_fn(
    decider: fn(SupervisionContext, &ActorRef, &FailureCause) -> (Directive, Option<FailureCause>),
    log_filter: fn(&FailureCause) -> bool,
  ) -> Self {
    Self {
      policy: Policy::StopWithFn { decider, log_filter },
      decider: None,
      decider_custom: true,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns the one-for-one strategy that restarts a failed child at most
  /// `max_retries` times.
  ///
  /// Mirrors `OneForOneStrategy(maxNrOfRetries = max_retries)` with a decider
  /// whose default case restarts. A child that fails while it is being started
  /// is stopped, as the default decider does for `ActorInitializationException`.
  pub fn one_for_one(max_retries: u32) -> Self {
    Self::one_for_one_with_window(RestartLimit::new(max_retries), RestartWindow::Unbounded)
  }

  /// Returns the one-for-one strategy that also restarts a child that fails
  /// while it is being started.
  ///
  /// Mirrors `OneForOneStrategy(maxNrOfRetries = max_retries)` with a decider
  /// that maps `ActorInitializationException` to `Restart`, as the ported test
  /// uses to count the startup attempts of a child that never starts.
  pub fn one_for_one_restarting_initialization_failures(max_retries: u32) -> Self {
    Self {
      policy: Policy::OneForOne {
        max_retries: RestartLimit::new(max_retries),
        window: RestartWindow::Unbounded,
        restart_initialization_failures: true,
      },
      decider: None,
      decider_custom: false,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns the one-for-one strategy with an optional retry maximum and a
  /// time window, mirroring `OneForOneStrategy(maxNrOfRetries, withinTimeRange)`.
  ///
  /// `max_retries` is the number of restarts allowed per child. Use
  /// [`RestartLimit::unlimited`] to omit the maximum. `window` is the time range
  /// the requests are counted in, as
  /// Pekko's `withinTimeRange`. The two parameters resolve as
  /// `ChildRestartStats.requestRestartPermission` does:
  ///
  /// - an omitted maximum with no window grants every restart request without counting it;
  /// - an omitted maximum with a finite window allows one restart per window, because a missing
  ///   maximum defaults to one inside the window algorithm;
  /// - a finite maximum with no window counts the restarts over the child's lifetime;
  /// - a finite maximum with a finite window counts them inside the window and reopens the count
  ///   once the window has expired.
  ///
  /// A finite window reads monotonic time from the system boundary or an
  /// installed clock, as the all-for-one strategy does. A child that fails
  /// while it is being started is stopped, as `one_for_one` does. The window is
  /// truncated to whole milliseconds and capped at 2_147_483_647 ms
  /// (`i32::MAX`), as Pekko's `withinTimeRange` is.
  pub fn one_for_one_with_window(max_retries: RestartLimit, window: RestartWindow) -> Self {
    Self {
      policy: Policy::OneForOne { max_retries, window, restart_initialization_failures: false },
      decider: None,
      decider_custom: false,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns the all-for-one strategy that restarts or stops every direct
  /// sibling together.
  ///
  /// Mirrors `AllForOneStrategy(maxNrOfRetries, withinTimeRange)(List(classOf[Exception]))`:
  /// the installed decider requests a restart for message-handling,
  /// initialization, and killed exceptions. Every sibling must grant restart
  /// permission before any sibling restarts; otherwise all siblings stop.
  /// [`SupervisorStrategy::with_decider`] replaces that decision when needed.
  /// `window` determines when the restart count resets. A finite window
  /// requires monotonic time from the system boundary or an installed clock, is
  /// truncated to whole milliseconds, and is capped at 2_147_483_647 ms
  /// (`i32::MAX`), as Pekko's `withinTimeRange` is.
  pub fn all_for_one(max_retries: u32, window: RestartWindow) -> Self {
    Self::all_for_one_with_window(RestartLimit::new(max_retries), window)
  }

  /// Returns the all-for-one strategy with an optional retry maximum and a
  /// time window, mirroring `AllForOneStrategy(maxNrOfRetries, withinTimeRange)(List(classOf[Exception]))`.
  ///
  /// `max_retries` is the number of restarts allowed per sibling. Use
  /// [`RestartLimit::unlimited`] to omit the maximum. `window` is the time
  /// range the requests are counted in, as Pekko's `withinTimeRange`. The two
  /// parameters resolve as `ChildRestartStats.requestRestartPermission` does:
  ///
  /// - an omitted maximum with no window grants every restart request without counting it;
  /// - an omitted maximum with a finite window allows one restart per window, because a missing
  ///   maximum defaults to one inside the window algorithm;
  /// - a finite maximum with no window counts the restarts over each sibling's lifetime;
  /// - a finite maximum with a finite window counts them inside the window and reopens the count
  ///   once the window has expired.
  ///
  /// The installed decider requests a restart for message-handling,
  /// initialization, and killed exceptions. Every sibling must grant restart
  /// permission before any sibling restarts; otherwise all siblings stop.
  /// [`SupervisorStrategy::with_decider`] replaces that decision when needed.
  /// A finite window requires monotonic time from the system boundary or an
  /// installed clock, is truncated to whole milliseconds, and is capped at
  /// 2_147_483_647 ms (`i32::MAX`), as Pekko's `withinTimeRange` is.
  pub fn all_for_one_with_window(max_retries: RestartLimit, window: RestartWindow) -> Self {
    Self {
      policy: Policy::AllForOne { max_retries, window },
      decider: Some(Arc::from(Box::new(|_ctx: SupervisionContext, child: &ActorRef, cause: &FailureCause| {
        restart_on_exception(child, cause)
      }) as Box<ContextDecider>)),
      decider_custom: false,
      child_terminated: None,
      logging_enabled: true,
      log_filter: None,
    }
  }

  /// Returns whether this strategy applies a restart or stop to all siblings.
  pub(crate) fn is_all_for_one(&self) -> bool {
    matches!(self.policy, Policy::AllForOne { .. })
  }

  /// Returns the per-child restart limit and time window a strategy checks
  /// against a child's [`RestartHistory`](fraktor_actor_domain::supervision::RestartHistory).
  ///
  /// Both all-for-one and one-for-one check the history when either the
  /// maximum or the window is finite. With neither, restarts leave the history
  /// unchanged. A finite window with an omitted maximum allows one restart.
  /// The reported window is truncated to whole milliseconds and capped at
  /// 2_147_483_647 ms (`i32::MAX`).
  pub(crate) fn restart_permission(&self) -> Option<(RetryLimit, Option<Duration>)> {
    match self.policy {
      | Policy::AllForOne { max_retries, window } | Policy::OneForOne { max_retries, window, .. } => {
        let max_retries = max_retries.retry_limit();
        match window.duration() {
          | Some(duration) => Some((max_retries.for_window(), Some(duration))),
          | None if max_retries.is_unlimited() => None,
          | None => Some((max_retries, None)),
        }
      },
      | Policy::RestartAlways | Policy::StopAlways | Policy::StopWithFn { .. } => None,
    }
  }

  /// Returns whether an unwindowed restart needs a cumulative record.
  ///
  /// An unlimited one-for-one policy grants requests without consuming a
  /// restart allowance. A later strategy can apply a limit to the same child.
  pub(crate) fn records_plain_restart(&self) -> bool {
    !matches!(self.policy, Policy::OneForOne { max_retries, .. } if max_retries.retry_limit().is_unlimited())
  }

  /// Returns this strategy with a decider that chooses per failing child.
  ///
  /// Mirrors `OneForOneStrategy()(decider)`: the decider replaces the default
  /// mapping of a failure kind to a directive. When no decider is installed,
  /// `SupervisorStrategy::decide` keeps its default mapping.
  ///
  /// The strategy owns the closure, and clones share that ownership until the
  /// last strategy holding it is dropped.
  pub fn with_decider<D>(mut self, decider: D) -> Self
  where
    D: Fn(&ActorRef, &FailureCause) -> Directive + Send + Sync + 'static,
  {
    self.decider = Some(Arc::from(Box::new(move |_ctx: SupervisionContext, child: &ActorRef, cause: &FailureCause| {
      decider(child, cause)
    }) as Box<ContextDecider>));
    self.decider_custom = true;
    self
  }

  /// Returns this strategy with a decider that also receives kernel facts
  /// about the parent's watch state and the failing child's [`ActorKind`](super::ActorKind).
  ///
  /// Mirrors Pekko's `ActorAdapter.supervisorStrategy` (`ActorAdapter.scala:236-277`),
  /// which queries `ActorCell.isWatching(ref)` and the child's actor class
  /// directly from the kernel.
  pub fn with_context_decider<D>(mut self, decider: D) -> Self
  where
    D: Fn(SupervisionContext, &ActorRef, &FailureCause) -> Directive + Send + Sync + 'static,
  {
    self.decider = Some(Arc::from(Box::new(decider) as Box<ContextDecider>));
    self.decider_custom = true;
    self
  }

  /// Returns whether the decider was installed by a caller through
  /// [`with_decider`](Self::with_decider), rather than being the decision
  /// the policy itself carries (the all-for-one strategy's built-in
  /// restart-on-exception decider is not a caller's).
  pub(crate) fn has_custom_decider(&self) -> bool {
    self.decider_custom
  }

  /// Returns this strategy with a hook that runs once a child has terminated.
  ///
  /// Mirrors overriding `SupervisorStrategy.handleChildTerminated`. The hook
  /// runs on the owner of the strategy, with the owner's context, after one of
  /// its children has stopped. The context's `sender()` is the sender of the
  /// message the owner last handled (the failed child, right after the owner
  /// decided for it), or dead letters when the owner holds no such record.
  /// The strategy owns the closure and shares it
  /// with clones, as [`SupervisorStrategy::with_decider`] does.
  pub fn with_child_terminated<H>(mut self, hook: H) -> Self
  where
    H: Fn(&mut ActorContext<'_>, &ActorRef, &[ActorRef]) + Send + Sync + 'static,
  {
    self.child_terminated =
      Some(Arc::from(Box::new(hook) as Box<dyn Fn(&mut ActorContext<'_>, &ActorRef, &[ActorRef]) + Send + Sync>));
    self
  }

  /// Controls supervision failure logging for `Resume`, `Restart`, and `Stop`.
  ///
  /// Mirrors `SupervisorStrategy.loggingEnabled` (default `true`). The
  /// strategy applies the chosen directive regardless of this setting.
  pub fn with_logging_enabled(mut self, logging_enabled: bool) -> Self {
    self.logging_enabled = logging_enabled;
    self
  }

  /// Returns whether failure logging is enabled for this strategy.
  pub fn is_logging_enabled(&self) -> bool {
    self.logging_enabled
  }

  /// Installs a predicate that decides whether a given child failure should be
  /// logged when [`is_logging_enabled`](Self::is_logging_enabled) is `true`.
  ///
  /// Typed parents (`ActorAdapter`) use this to suppress duplicate parent
  /// supervision logs for failures already handled by typed supervision,
  /// mirroring `ActorAdapter.scala:240-243`.
  pub fn with_log_filter<F>(mut self, filter: F) -> Self
  where
    F: Fn(&FailureCause) -> bool + Send + Sync + 'static,
  {
    self.log_filter = Some(Arc::from(Box::new(filter) as Box<dyn Fn(&FailureCause) -> bool + Send + Sync>));
    self
  }

  /// Returns whether a per-failure logging filter is installed.
  pub(crate) fn has_log_filter(&self) -> bool {
    self.log_filter.is_some() || matches!(self.policy, Policy::StopWithFn { .. })
  }

  /// Returns whether this strategy should log `cause`.
  pub fn should_log_failure(&self, cause: &FailureCause) -> bool {
    if !self.logging_enabled {
      return false;
    }
    if let Some(filter) = &self.log_filter {
      return filter(cause);
    }
    if let Policy::StopWithFn { log_filter, .. } = self.policy {
      return log_filter(cause);
    }
    true
  }

  /// Returns whether `other` equals this strategy as Pekko's strategies
  /// compare.
  ///
  /// `OneForOneStrategy` and `AllForOneStrategy` are case classes whose
  /// first parameter list is `maxNrOfRetries`, `withinTimeRange` and
  /// `loggingEnabled`; the decider is in the second list, which case-class
  /// equality does not read (`FaultHandling.scala`). The default and the
  /// stopping strategy are `OneForOneStrategy()` with an unlimited count and
  /// an infinite range.
  pub(crate) fn equals_as_pekko(&self, other: &Self) -> bool {
    self.pekko_parameters() == other.pekko_parameters() && self.logging_enabled == other.logging_enabled
  }

  /// The family, the count and the range that Pekko's case-class equality reads.
  fn pekko_parameters(&self) -> (bool, Option<u32>, Option<Duration>) {
    match self.policy {
      | Policy::RestartAlways | Policy::StopAlways | Policy::StopWithFn { .. } => (false, None, None),
      | Policy::OneForOne { max_retries, window, .. } => (false, max_retries.maximum(), window.duration()),
      | Policy::AllForOne { max_retries, window } => (true, max_retries.maximum(), window.duration()),
    }
  }

  /// Replaces the retry limit of a one-for-one or restart-always strategy.
  ///
  /// Mirrors `OneForOneStrategy.withMaxNrOfRetries`, which copies the
  /// strategy with the new maximum and keeps its decider
  /// (`FaultHandling.scala`). A default or stopping strategy becomes a
  /// one-for-one strategy whose decider is the one it decided with, so
  /// `Kill`, a death pact and a failure that is not an exception keep their
  /// directives.
  pub(crate) fn with_max_nr_of_retries(mut self, max_retries: RestartLimit) -> Self {
    self.policy = match self.policy {
      | Policy::OneForOne { window, restart_initialization_failures, .. } => {
        Policy::OneForOne { max_retries, window, restart_initialization_failures }
      },
      | Policy::RestartAlways => {
        self.keep_decider(Self::default_decider);
        Policy::OneForOne { max_retries, window: RestartWindow::Unbounded, restart_initialization_failures: false }
      },
      | Policy::StopAlways | Policy::StopWithFn { .. } => {
        self.keep_decider(|_child, cause| match cause.kind() {
          | FailureKind::NonException => Directive::Escalate,
          | _ => Directive::Stop,
        });
        Policy::OneForOne { max_retries, window: RestartWindow::Unbounded, restart_initialization_failures: false }
      },
      | Policy::AllForOne { window, .. } => Policy::AllForOne { max_retries, window },
    };
    self
  }

  /// Returns this strategy with the logging setting, the log filter and the
  /// child-terminated hook of `other`.
  ///
  /// A strategy that wraps another one's decisions, as
  /// `BackoffOnRestartSupervisor.supervisorStrategy` builds a new
  /// `OneForOneStrategy` with the given strategy's `loggingEnabled`, keeps
  /// how the wrapped strategy logs and reacts to a terminated child.
  pub(crate) fn with_observers_of(mut self, other: &Self) -> Self {
    self.logging_enabled = other.logging_enabled;
    self.log_filter = other.log_filter.clone();
    if self.log_filter.is_none() {
      if let Policy::StopWithFn { log_filter, .. } = other.policy {
        self.log_filter = Some(Arc::from(Box::new(log_filter) as Box<LogFilter>));
      }
    }
    self.child_terminated = other.child_terminated.clone();
    self
  }

  /// Installs `decider` as the decision the policy made, unless a caller's
  /// decider is already installed.
  fn keep_decider<D>(&mut self, decider: D)
  where
    D: Fn(&ActorRef, &FailureCause) -> Directive + Send + Sync + 'static,
  {
    if self.decider.is_none() {
      self.decider =
        Some(Arc::from(Box::new(move |_ctx: SupervisionContext, child: &ActorRef, cause: &FailureCause| {
          decider(child, cause)
        }) as Box<ContextDecider>));
      self.decider_custom = true;
    }
  }

  /// Returns the finite retry maximum when one is configured, or `None` when
  /// retries are unbounded.
  pub(crate) fn max_nr_of_retries(&self) -> Option<u32> {
    match self.policy {
      | Policy::OneForOne { max_retries, .. } | Policy::AllForOne { max_retries, .. } => max_retries.maximum(),
      | Policy::RestartAlways | Policy::StopAlways | Policy::StopWithFn { .. } => None,
    }
  }

  /// Returns the finite time window of a one-for-one or all-for-one strategy.
  pub(crate) fn within_time_range(&self) -> Option<Duration> {
    match self.policy {
      | Policy::OneForOne { window, .. } | Policy::AllForOne { window, .. } => window.duration(),
      | Policy::RestartAlways | Policy::StopAlways | Policy::StopWithFn { .. } => None,
    }
  }

  /// Returns the action to take for a failed child.
  ///
  /// `failure` is the kind of failure the child raised. Restart limits and time
  /// windows are enforced afterwards through [`Self::restart_permission`] and
  /// [`RestartHistory::request_permission`](fraktor_actor_domain::supervision::RestartHistory::request_permission),
  /// matching Pekko's split between `decider` and `processFailure`.
  pub(crate) fn decide(&self, failure: FailureKind) -> Directive {
    let policy = match self.policy {
      | Policy::RestartAlways => SupervisionPolicy::Default,
      | Policy::StopAlways | Policy::StopWithFn { .. } => SupervisionPolicy::StopAlways,
      | Policy::AllForOne { .. } => SupervisionPolicy::AllForOne,
      | Policy::OneForOne { restart_initialization_failures, .. } => {
        SupervisionPolicy::OneForOne { restart_initialization_failures }
      },
    };
    from_domain_directive(policy.decide(failure.to_domain()))
  }

  /// Returns the action to take for the failed `child`.
  ///
  /// Applies the installed [`Decider`] when there is one, so the decider sees
  /// the failing child's handle, and falls back to [`SupervisorStrategy::decide`]
  /// otherwise. Mirrors a Pekko `Decider`, whose `sender()` is the failing
  /// child. Restart limits are checked afterwards via [`Self::restart_permission`].
  /// Returns the action to take for the failed `child` given kernel
  /// [`SupervisionContext`] facts.
  pub(crate) fn decide_for_child_with_context(
    &self,
    context: SupervisionContext,
    child: &ActorRef,
    cause: &FailureCause,
  ) -> Directive {
    self.decide_for_child_with_context_recording(context, child, cause).0
  }

  /// Like [`Self::decide_for_child_with_context`], returning any failure cause
  /// that a recording decider chose to record for a watched child.
  pub(crate) fn decide_for_child_with_context_recording(
    &self,
    context: SupervisionContext,
    child: &ActorRef,
    cause: &FailureCause,
  ) -> (Directive, Option<FailureCause>) {
    if let Some(decider) = &self.decider {
      return (decider(context, child, cause), None);
    }
    if let Policy::StopWithFn { decider, .. } = self.policy {
      return decider(context, child, cause);
    }
    (self.decide(cause.kind()), None)
  }

  /// Runs the child-terminated hook, if one is installed.
  pub(crate) fn handle_child_terminated(
    &self,
    context: &mut ActorContext<'_>,
    child: &ActorRef,
    children: &[ActorRef],
  ) {
    if let Some(hook) = &self.child_terminated {
      hook(context, child, children);
    }
  }

  /// Returns whether a child-terminated hook is installed.
  pub(crate) fn has_child_terminated(&self) -> bool {
    self.child_terminated.is_some()
  }
}

impl fmt::Debug for SupervisorStrategy {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.policy {
      | Policy::RestartAlways => formatter.write_str("SupervisorStrategy::RestartAlways"),
      | Policy::StopAlways | Policy::StopWithFn { .. } => formatter.write_str("SupervisorStrategy::StopAlways"),
      | Policy::OneForOne { max_retries, window, restart_initialization_failures } => formatter
        .debug_struct("SupervisorStrategy::OneForOne")
        .field("max_retries", &max_retries)
        .field("window", &window)
        .field("restart_initialization_failures", &restart_initialization_failures)
        .finish(),
      | Policy::AllForOne { max_retries, window } => formatter
        .debug_struct("SupervisorStrategy::AllForOne")
        .field("max_retries", &max_retries)
        .field("window", &window)
        .finish(),
    }
  }
}
