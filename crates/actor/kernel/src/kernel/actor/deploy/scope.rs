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

//! The scope a deployment assigns to the actors it creates.

use core::{any::Any, fmt::Debug};

use crate::kernel::{message::Message, sync::Arc};

/// The scope of a deployment that gives one.
///
/// Mirrors the open trait `org.apache.pekko.actor.Scope` (`Deployer.scala:173-184`). A scope tells an actor
/// reference provider where the actors of a deployment live, and carries what the provider needs for that.
/// [`LocalScope`](super::LocalScope) is the scope of this crate, and a provider may bring scopes of its own.
///
/// The original's `NoScopeGiven` is no scope here. It is the
/// [`DeploySetting::NotGiven`](fraktor_actor_kernel_domain::actor::DeploySetting::NotGiven) of a deployment, and
/// `None` in [`with_fallback`](Self::with_fallback).
///
/// ```
/// use core::any::Any;
///
/// use fraktor_actor_kernel::kernel::{
///   actor::deploy::{Deploy, Scope},
///   message::Message,
///   sync::Arc,
/// };
///
/// #[derive(Clone, Debug, PartialEq)]
/// struct ZoneScope(String);
///
/// impl Scope for ZoneScope {
///   fn with_fallback(&self, _other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>> {
///     Some(Arc::new(self.clone()))
///   }
///
///   fn equals(&self, other: &dyn Scope) -> bool {
///     other.downcast_ref::<Self>() == Some(self)
///   }
///
///   fn to_message(&self) -> Message {
///     Message::new(self.clone())
///   }
/// }
///
/// let scope: Arc<dyn Scope> = Arc::new(ZoneScope(String::from("east")));
/// let deploy = Deploy { scope: scope.into(), ..Deploy::default() };
/// assert!(deploy.scope.given().is_some_and(|scope| scope.downcast_ref::<ZoneScope>().is_some()));
/// ```
pub trait Scope: Any + Debug + Send + Sync {
  /// Returns the scope of a deployment that gives this scope and is layered over one that gives `other`.
  ///
  /// `None` is the original's `NoScopeGiven`, as the argument and as the answer. This scope should take
  /// precedence over `other` in general (`Deployer.scala:175-182`).
  fn with_fallback(&self, other: Option<&Arc<dyn Scope>>) -> Option<Arc<dyn Scope>>;

  /// Returns whether `other` is an equal scope of the same type, which is how [`Deploy`](super::Deploy) compares
  /// its scope (`Deployer.scala:151`).
  fn equals(&self, other: &dyn Scope) -> bool;

  /// Returns this scope as a message with the scope's own type, for which the serialization of a deployment
  /// looks the serializer up (`DaemonMsgCreateSerializer.scala:76-81`).
  fn to_message(&self) -> Message;
}

impl dyn Scope {
  /// Returns this scope as a `T`, or `None` when it has another type.
  #[must_use]
  pub fn downcast_ref<T: Scope>(&self) -> Option<&T> {
    (self as &dyn Any).downcast_ref()
  }
}

impl PartialEq for dyn Scope {
  fn eq(&self, other: &Self) -> bool {
    self.equals(other)
  }
}

impl Eq for dyn Scope {}
