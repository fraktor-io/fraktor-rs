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

//! The built-in system guardian actor for `/system`
//! (`LocalActorRefProvider.SystemGuardian`, `ActorRefProvider.scala:338-381`).

use alloc::vec::Vec;

use fraktor_actor_kernel_domain::actor::actor_ref_provider::{
  SystemGuardianAction, SystemGuardianEvent, SystemGuardianPhase,
};

use super::StopChild;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::supervision::{ActorError, FailureCause, SupervisorStrategy};
use crate::kernel::actor::system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone};
use crate::kernel::actor::{Actor, ActorContext, Terminated};
use crate::kernel::message::Message;

/// Built-in guardian actor running at `/system`.
///
/// Mirrors `LocalActorRefProvider.SystemGuardian`
/// (`ActorRefProvider.scala:338-381`):
/// - Watches `/user` (registered by startup via `Watch`).
/// - Accepts `RegisterTerminationHook` and `StopChild` while running.
/// - On `Terminated(/user)`, sends `TerminationHook` to every registered hook
///   and waits until every hook has answered `TerminationHookDone` or
///   terminated.
/// - Once no hook remains, stops default loggers and stops itself.
/// - `pre_restart` is empty so children and hooks survive a restart (`:380`).
pub(crate) struct SystemGuardian {
  user_guardian: ActorRef,
  phase: SystemGuardianPhase,
  termination_hooks: Vec<ActorRef>,
}

impl SystemGuardian {
  /// Creates `/system` watching `user_guardian`.
  pub(crate) fn new(user_guardian: ActorRef) -> Self {
    Self { user_guardian, phase: SystemGuardianPhase::Running, termination_hooks: Vec::new() }
  }

  fn stop_default_loggers(context: &mut ActorContext<'_>) {
    if let Some(stream) = context.event_stream() {
      for logger in stream.stop_default_loggers() {
        context.stop(&logger);
      }
    }
  }
}

impl Actor for SystemGuardian {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let sender = context.sender();
    let self_ref = context.self_ref();
    let (event, removed_target) = if message.is::<RegisterTerminationHook>() {
      (
        SystemGuardianEvent::RegisterHook {
          from_dead_letters: sender.is_dead_letters(),
          is_self: sender == self_ref || sender.is_detached(),
        },
        None,
      )
    } else if message.is::<StopChild>() {
      (SystemGuardianEvent::StopChild, None)
    } else if let Some(terminated) = message.downcast_ref::<Terminated>() {
      let target = terminated.target();
      if target == &self.user_guardian {
        (SystemGuardianEvent::UserTerminated { has_hooks: !self.termination_hooks.is_empty() }, None)
      } else {
        let remaining = self.termination_hooks.iter().filter(|hook| *hook != target).count();
        (SystemGuardianEvent::HookTerminated { remaining_hooks_after_removal: remaining }, Some(target.clone()))
      }
    } else if message.is::<TerminationHookDone>() {
      let remaining = self.termination_hooks.iter().filter(|hook| *hook != &sender).count();
      (SystemGuardianEvent::HookDone { remaining_hooks_after_removal: remaining }, Some(sender.clone()))
    } else {
      (SystemGuardianEvent::Other, None)
    };

    let (next, action) = self.phase.transition(event);
    self.phase = next;

    match action {
      | SystemGuardianAction::RegisterAndWatchHook => {
        if !self.termination_hooks.contains(&sender) {
          self.termination_hooks.push(sender.clone());
        }
        context.watch(&sender);
      },
      | SystemGuardianAction::StopChild => {
        if let Some(stop_child) = message.downcast_ref::<StopChild>() {
          context.stop(&stop_child.child);
        }
      },
      | SystemGuardianAction::RemoveHook => {
        if let Some(target) = removed_target {
          self.termination_hooks.retain(|hook| hook != &target);
          if message.is::<TerminationHookDone>() {
            context.unwatch(&target);
          }
        }
      },
      | SystemGuardianAction::NotifyHooks => {
        for hook in &self.termination_hooks {
          hook.tell(TerminationHook, self_ref.clone());
        }
      },
      | SystemGuardianAction::StopLoggersAndSelf => {
        if let Some(target) = removed_target {
          if message.is::<TerminationHookDone>() {
            context.unwatch(&target);
          }
        }
        self.termination_hooks.clear();
        Self::stop_default_loggers(context);
        context.stop(&self_ref);
      },
      | SystemGuardianAction::Unhandled => {
        context.unhandled(message);
      },
      | SystemGuardianAction::Ignore => {},
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.termination_hooks.clear();
    if self.phase != SystemGuardianPhase::Stopped {
      self.phase = SystemGuardianPhase::Stopped;
      Self::stop_default_loggers(context);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }
}
