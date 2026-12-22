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

//! Interceptor that logs incoming messages and signals before delegation.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::{any::Any, fmt, marker::PhantomData};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{
    AnyBehaviorInterceptor, Behavior, BehaviorInterceptor, PartialReceive, ReceiveTarget, Signal, SignalTarget,
  },
  context::ActorContext,
  internal::context::erased::{ErasedContextView, RewrapBehaviorFn},
  logging::LogOptions,
};

/// Logs every message and signal delivered to the wrapped behavior according
/// to [`LogOptions`] before forwarding it.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.LogMessagesInterceptor`
/// (`InterceptorImpl.scala:154-204`).
pub(crate) struct LogMessagesInterceptor<T: fmt::Display + Send + 'static> {
  opts: LogOptions,
  _marker: PhantomData<fn(T)>,
}

impl<T: fmt::Display + Send + 'static> LogMessagesInterceptor<T> {
  pub(crate) const fn new(opts: LogOptions) -> Self {
    Self { opts, _marker: PhantomData }
  }

  fn log_entry(&self, ctx: &mut dyn ActorContext<T>, text: &str) {
    if !self.opts.enabled() {
      return;
    }
    let level = self.opts.level();
    match self.opts.logger() {
      | Some(logger) => logger.log(level, text, None, None),
      | None => ctx.log().log(level, text, None, None),
    }
  }

  fn format_signal(signal: &Signal) -> String {
    match signal {
      | Signal::PreRestart => String::from("PreRestart"),
      | Signal::PostStop => String::from("PostStop"),
      | Signal::Terminated(terminated) => format!("Terminated({})", terminated.actor_ref().path()),
      | Signal::ChildFailed(failed) => format!("ChildFailed({})", failed.actor_ref().path()),
      | Signal::MessageAdaptionFailure(failure) => format!("MessageAdaptionFailure({failure:?})"),
      | Signal::Supervisor(supervisor) => format!("{supervisor:?}"),
      | Signal::PoisonPill => String::from("PoisonPill"),
    }
  }

  fn format_any(value: &(dyn Any + Send)) -> String {
    if let Some(v) = value.downcast_ref::<String>() {
      return v.clone();
    }
    if let Some(v) = value.downcast_ref::<&'static str>() {
      return (*v).to_string();
    }
    if let Some(v) = value.downcast_ref::<i32>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<i64>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<u32>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<u64>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<usize>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<isize>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<bool>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<f64>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<f32>() {
      return v.to_string();
    }
    if let Some(v) = value.downcast_ref::<char>() {
      return v.to_string();
    }
    String::from("<message>")
  }
}

impl<T: fmt::Display + Send + 'static> BehaviorInterceptor<T, T> for LogMessagesInterceptor<T> {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: T,
    target: &ReceiveTarget<'_, T>,
  ) -> Result<PartialReceive<T>, ActorError> {
    if self.opts.enabled() {
      let text = format!("actor [{}] received message: {message}", ctx.self_ref().path());
      self.log_entry(ctx, &text);
    }
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
    target: &SignalTarget<'_, T>,
  ) -> Result<Behavior<T>, ActorError> {
    if self.opts.enabled() {
      let signal_text = Self::format_signal(signal);
      let text = format!("actor [{}] received signal: {signal_text}", ctx.self_ref().path());
      self.log_entry(ctx, &text);
    }
    target.apply(ctx, signal)
  }

  fn around_bypassed_message(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
    target: &Behavior<T>,
    rewrap: Option<RewrapBehaviorFn<'_, T>>,
  ) -> Result<Behavior<T>, ActorError> {
    if self.opts.enabled() {
      let msg_text = Self::format_any(&*message);
      let text = format!("actor [{}] received message: {msg_text}", ctx.self_ref().path());
      self.log_entry(ctx, &text);
    }
    ErasedContextView::<T>::deliver_bypassed(ctx, target, rewrap, message)
  }

  fn is_same(&self, other: &AnyBehaviorInterceptor<'_>) -> bool {
    other.downcast_ref::<Self>().is_some_and(|other| other.opts == self.opts)
  }
}
