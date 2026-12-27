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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Verification of the dispatchers, the mailbox, and the router that a creation
//! names, and the errors that refuse it.

use alloc::{
  format,
  string::{String, ToString},
};

use fraktor_actor_port::PanicPayload;

use super::{
  super::executor_value::{ExecutorState, SharedTables},
  DispatcherLookup, MailboxPlan,
};
use crate::kernel::{
  actor::{
    actor_path::ActorPath, actor_ref::next_actor_uid, dispatch_settings::DEFAULT_MAILBOX_ID, error::ConfigurationError,
    supervision::ErrorCause, Props,
  },
  dispatch::{DispatcherKind, DEFAULT_DISPATCHER_ID},
};

impl SharedTables {
  /// Returns the dispatcher id a name selects, treating the empty
  /// string as the default id Pekko uses for an unspecified name.
  pub(in super::super) fn effective_dispatcher(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_DISPATCHER_ID,
    }
  }

  /// Returns the mailbox id a name selects, treating the empty string
  /// as the default id Pekko uses for an unspecified name.
  pub(in super::super) fn effective_mailbox(id: Option<&str>) -> &str {
    match id {
      | Some(id) if !id.is_empty() => id,
      | _ => DEFAULT_MAILBOX_ID,
    }
  }

  /// Builds the outer `ConfigurationError` matching
  /// `ActorRefProvider.scala:723-725` with `inner` attached as its source.
  pub(in super::super) fn configuration_problem(
    path: &ActorPath,
    dispatcher: &str,
    mailbox: &str,
    inner: String,
  ) -> ConfigurationError {
    ConfigurationError::with_source(
      format!("configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]"),
      ConfigurationError::new(inner),
    )
  }

  /// Builds the message of `ActorRefProvider.scala:723-725` for a queue
  /// factory that threw while creating the actor at `path`.
  pub(in super::super) fn queue_problem(path: &ActorPath, props: &Props) -> String {
    let dispatcher = Self::effective_dispatcher(props.dispatcher());
    let mailbox = Self::effective_mailbox(props.mailbox());
    format!("configuration problem while creating [{path}] with dispatcher [{dispatcher}] and mailbox [{mailbox}]")
  }

  /// Answers a queue factory that threw while creating an actor: the
  /// creation is refused with a `ConfigurationError` that keeps the
  /// thrown value as its cause (`ActorRefProvider.scala:720-725`).
  pub(in super::super) fn refuse_queue(problem: String, payload: PanicPayload) -> ConfigurationError {
    ConfigurationError::with_thrown(problem, ErrorCause::from_payload(payload))
  }

  /// Verifies the configuration of a creation at `path`, in Pekko's
  /// order: the dispatcher, then the mailbox, then a router left to be
  /// taken from a deployment that names none. Returns the mailbox of the
  /// actor at `path`: the plain actor, or the head of a router.
  pub(in super::super) fn verify_configuration(
    &self,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    if let Some(plan) = self.cached_default_plan(props) {
      return Ok(plan);
    }
    self.inner.with(|s| self.verify_configuration_in(s, props, path))
  }

  pub(in super::super) fn verify_configuration_in(
    &self,
    s: &ExecutorState,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    let head = props
      .router()
      .map(|router| router.router_dispatcher.as_deref())
      .or_else(|| props.group_router().map(|group| group.router_dispatcher.as_deref()))
      .or_else(|| props.router_from_config().map(|from_config| from_config.router_dispatcher.as_deref()))
      .or_else(|| props.custom_router().map(|_| None));
    if let Some(head) = head {
      return self.verify_router_configuration_in(s, head, props, path);
    }
    let dispatcher = props.dispatcher();
    let name = dispatcher.unwrap_or(DEFAULT_DISPATCHER_ID);
    let mailbox_name = Self::effective_mailbox(props.mailbox());
    let found = match self.lookup_dispatcher_in(s, dispatcher) {
      | DispatcherLookup::Undefined => {
        return Err(ConfigurationError::new(format!("Dispatcher [{name}] not configured for path {path}")));
      },
      | DispatcherLookup::Broken(error) => {
        return Err(Self::configuration_problem(path, name, mailbox_name, error.to_string()));
      },
      | found => found,
    };
    Self::verify_mailbox(s, props, path)?;
    self
      .plan_mailbox_in(s, &found, props.mailbox(), props.mailbox_requirement())
      .map_err(|error| Self::configuration_problem(path, Self::effective_dispatcher(dispatcher), mailbox_name, error))
  }

  /// Verifies a router creation at `path` in Pekko's order
  /// (`ActorRefProvider.scala:734-762`, `routing/RoutedActorRef.scala:48-53`):
  /// 1. `hasDispatcher` for routees, then router (unwrapped);
  /// 2. inside the router `try`: router dispatcher lookup, router mailbox,
  ///    routee dispatcher lookup, routee mailbox, `BalancingDispatcher` head
  ///    refusal, and `FromConfig` verification.
  fn verify_router_configuration_in(
    &self,
    s: &ExecutorState,
    head: Option<&str>,
    props: &Props,
    path: &ActorPath,
  ) -> Result<MailboxPlan, ConfigurationError> {
    let routee = props.dispatcher();
    let routee_name = Self::effective_dispatcher(routee);
    let routee_lookup = self.lookup_dispatcher_in(s, routee);
    if matches!(routee_lookup, DispatcherLookup::Undefined) {
      return Err(ConfigurationError::new(format!("Dispatcher [{routee_name}] not configured for routees of {path}")));
    }
    let head_lookup = self.lookup_dispatcher_in(s, Some(head.unwrap_or(DEFAULT_DISPATCHER_ID)));
    let mailbox_name = Self::effective_mailbox(props.mailbox());
    let wrap = |inner: String| {
      ConfigurationError::with_source(
        Self::router_problem(path, head, routee, mailbox_name),
        ConfigurationError::new(inner),
      )
    };
    let resolved_head = match &head_lookup {
      | DispatcherLookup::Configured(dispatcher) => dispatcher.id,
      | DispatcherLookup::Undefined => {
        return Err(ConfigurationError::new(format!("Dispatcher [{routee_name}] not configured for router of {path}")));
      },
      | DispatcherLookup::Broken(error) => return Err(wrap(error.to_string())),
    };
    if !Self::has_mailbox_in(s, props.mailbox()) {
      let mailbox = props.mailbox().unwrap_or_default();
      return Err(wrap(format!("Mailbox Type [{mailbox}] not configured")));
    }
    let head_plan = self.plan_mailbox_in(s, &head_lookup, props.mailbox(), None).map_err(wrap)?;
    if let DispatcherLookup::Broken(error) = &routee_lookup {
      return Err(wrap(error.to_string()));
    }
    self.plan_mailbox_in(s, &routee_lookup, props.mailbox(), props.mailbox_requirement()).map_err(wrap)?;
    if s.dispatchers.kind_of(resolved_head) == Some(DispatcherKind::Balancing) {
      let uid = next_actor_uid();
      return Err(wrap(format!(
        "Configuration for Actor[{path}#{uid}] is invalid - you can not use a 'BalancingDispatcher' as a Router's dispatcher, you can however use it for the routees."
      )));
    }
    if props.router_from_config().is_some() {
      return Err(Self::missing_router_configuration(path, head, routee, mailbox_name));
    }
    Ok(head_plan)
  }

  /// Refuses a creation at `path` from `props` that name an undefined mailbox.
  fn verify_mailbox(s: &ExecutorState, props: &Props, path: &ActorPath) -> Result<(), ConfigurationError> {
    if Self::has_mailbox_in(s, props.mailbox()) {
      return Ok(());
    }
    let mailbox = props.mailbox().unwrap_or_default();
    Err(Self::configuration_problem(
      path,
      Self::effective_dispatcher(props.dispatcher()),
      mailbox,
      format!("Mailbox Type [{mailbox}] not configured"),
    ))
  }
}
