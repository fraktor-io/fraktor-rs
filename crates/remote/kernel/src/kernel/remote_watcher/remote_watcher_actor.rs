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

//! The system actor behind remote death watch (`RemoteWatcher.scala:104-203`).

use alloc::vec::Vec;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    deploy::{Deploy, Scope},
    dispatch_settings::{MailboxRequirement, MailboxSemantics},
    scheduler::Cancellable,
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  message::Message,
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::{Address, DeploySetting};
use fraktor_remote_kernel_domain::remote_watcher::RemoteWatchEligibility;

use super::{
  ExpectedFirstHeartbeat, HeartbeatTick, ReapUnreachableTick, RemoteWatcher, RemoteWatcherSettings, UnwatchRemote,
  WatchRemote, WatcherEffect, WatcherEffectSink, WatcherStatsQuery,
};
use crate::kernel::{
  failure_detector::{FailureDetector, FailureDetectorRegistry},
  serialization::artery::{ArteryHeartbeat, ArteryHeartbeatRsp},
};

/// Owns the watch table, failure detectors and periodic tasks of one system.
pub struct RemoteWatcherActor<F, D, S> {
  watcher: RemoteWatcher<F, D>,
  settings: RemoteWatcherSettings,
  sink: S,
  tasks: Vec<Arc<dyn Cancellable>>,
}

impl<F, D, S> RemoteWatcherActor<F, D, S> {
  fn cancel_tasks(&mut self) {
    for task in self.tasks.drain(..) {
      task.cancel();
    }
  }
}

impl<F, D, S> Drop for RemoteWatcherActor<F, D, S> {
  fn drop(&mut self) {
    self.cancel_tasks();
  }
}

impl<F, D, S> RemoteWatcherActor<F, D, S>
where
  F: FnMut() -> D + Send + 'static,
  D: FailureDetector + Send + 'static,
  S: WatcherEffectSink + 'static,
{
  /// Builds a local actor on the internal dispatcher. Each incarnation gets a fresh registry.
  #[must_use]
  pub fn props(
    settings: RemoteWatcherSettings,
    registry: impl Fn() -> FailureDetectorRegistry<Address, F, D> + Send + Sync + 'static,
    sink: S,
  ) -> Props
  where
    S: Clone,
  {
    Props::new(move || Self {
      watcher: RemoteWatcher::new(registry()),
      settings,
      sink: sink.clone(),
      tasks: Vec::new(),
    })
    .with_dispatcher(INTERNAL_DISPATCHER_ID)
    .with_deploy(&Deploy { scope: DeploySetting::Given(Scope::Local), ..Deploy::default() })
  }

  fn change_watch(
    &mut self,
    context: &ActorContext<'_>,
    watchee: &ActorRef,
    watcher: &ActorRef,
    watching: bool,
  ) -> Result<Vec<WatcherEffect>, ActorError> {
    if watcher == &context.self_ref() {
      return Err(ActorError::message("RemoteWatcher cannot register itself as a watcher"));
    }
    match RemoteWatchEligibility::decide(
      self.settings.has_cluster,
      self.settings.use_unsafe_remote_features_outside_cluster,
    ) {
      | RemoteWatchEligibility::DeniedOutsideCluster => {
        self.sink.warn_disabled(watchee, watcher, watching);
        Ok(Vec::new())
      },
      | RemoteWatchEligibility::Allowed if watching => Ok(self.watcher.watch_remote(watchee.into(), watcher.into())),
      | RemoteWatchEligibility::Allowed => Ok(self.watcher.unwatch_remote(&watchee.into(), &watcher.into()).1),
    }
  }

  fn run_effects(&self, context: &mut ActorContext<'_>, effects: Vec<WatcherEffect>) -> Result<(), ActorError> {
    for effect in effects {
      if let WatcherEffect::ScheduleExpectedFirstHeartbeat { address } = effect {
        let receiver = context.self_ref();
        context
          .scheduler()
          .schedule_once_message(
            self.settings.heartbeat_expected_response_after,
            receiver.clone(),
            Message::new(ExpectedFirstHeartbeat { from: address }),
            receiver.no_sender(),
            context.dispatcher(),
          )
          .map_err(ActorError::custom)?;
      } else {
        self.sink.apply(context, effect);
      }
    }
    Ok(())
  }
}

fn repeat(context: &ActorContext<'_>, delay: Duration, message: Message) -> Result<Arc<dyn Cancellable>, ActorError> {
  let receiver = context.self_ref();
  context
    .scheduler()
    .schedule_with_fixed_delay_message(
      delay,
      delay,
      receiver.clone(),
      message,
      receiver.no_sender(),
      context.dispatcher(),
    )
    .map_err(ActorError::custom)
}

impl<F, D, S> Actor for RemoteWatcherActor<F, D, S>
where
  F: FnMut() -> D + Send + 'static,
  D: FailureDetector + Send + 'static,
  S: WatcherEffectSink + 'static,
{
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxSemantics::Unbounded.into())
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.tasks.push(repeat(context, self.settings.heartbeat_interval, Message::new(HeartbeatTick))?);
    match repeat(context, self.settings.unreachable_reaper_interval, Message::new(ReapUnreachableTick)) {
      | Ok(task) => self.tasks.push(task),
      | Err(error) => {
        self.cancel_tasks();
        return Err(error);
      },
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.cancel_tasks();
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let effects = if message.is::<HeartbeatTick>() {
      self.watcher.heartbeat_tick()
    } else if message.is::<ArteryHeartbeat>() {
      context.sender().tell(ArteryHeartbeatRsp::new(context.system().uid().cast_unsigned()), context.self_ref());
      return Ok(());
    } else if let Some(response) = message.downcast_ref::<ArteryHeartbeatRsp>() {
      self.watcher.receive_heartbeat_rsp(context.sender().path().root().address(), response.uid())
    } else if message.is::<ReapUnreachableTick>() {
      self.watcher.reap_unreachable()
    } else if let Some(timer) = message.downcast_ref::<ExpectedFirstHeartbeat>() {
      self.watcher.trigger_first_heartbeat(&timer.from);
      return Ok(());
    } else if let Some(add) = message.downcast_ref::<WatchRemote>() {
      self.change_watch(context, &add.watchee, &add.watcher, true)?
    } else if let Some(remove) = message.downcast_ref::<UnwatchRemote>() {
      self.change_watch(context, &remove.watchee, &remove.watcher, false)?
    } else if let Some(event) = message.downcast_ref::<Terminated>() {
      self.watcher.terminated(&event.target().into(), event.existence_confirmed(), event.address_terminated())
    } else if message.is::<WatcherStatsQuery>() {
      context.sender().tell(self.watcher.stats(), context.self_ref());
      return Ok(());
    } else {
      context.unhandled(message);
      return Ok(());
    };
    self.run_effects(context, effects)
  }
}
