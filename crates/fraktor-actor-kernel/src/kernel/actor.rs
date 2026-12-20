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

//! Actors, their context, and the recipes that create them.
//! The behaviour of an actor.

mod actor_context;
mod actor_creation_error;
mod actor_identity;
mod actor_killed_exception;
pub mod actor_path;
pub mod actor_ref;
pub mod actor_selection;
pub mod actor_system;
pub mod address;
mod behavior_stack;
mod classic_actor_system_provider;
mod configuration_exception;
mod custom_router_config;
pub mod dead_letter;
mod debug_settings;
pub mod deploy;
mod diagnostic_actor_adapter;
mod diagnostic_actor_logging;
pub mod dispatch_settings;
mod dropped;
pub mod extension;
mod from_config;
pub mod fsm;
mod function_ref;
mod group_router_config;
mod identify;
mod illegal_state_exception;
mod invalid_actor_name_exception;
mod invalid_message_exception;
mod kill;
pub mod logging;
mod logging_settings;
mod not_influence_receive_timeout;
mod poison_pill;
mod pool_kind;
mod props;
mod provider_selection;
mod receive;
mod receive_timeout;
mod receive_timeout_setting;
mod receive_timeout_state;
mod router_config;
pub mod scheduler;
mod scheduler_settings;
pub mod setup;
mod shared_trampoline;
mod stash_overflow_exception;
mod status;
pub mod supervision;
pub mod system_guardian;
mod terminated;
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub mod test_support;
pub mod timer;
mod unhandled_message;
mod unsupported_operation_exception;
mod watch_notice;
#[cfg(test)]
mod watch_with_registration_mbt_test;
#[cfg(test)]
mod watch_with_stash_mbt_test;

pub use actor_context::ActorContext;
pub use actor_creation_error::ActorCreationError;
pub use actor_identity::ActorIdentity;
pub use actor_killed_exception::ActorKilledException;
pub(crate) use behavior_stack::BehaviorStack;
pub(crate) use behavior_stack::Running;
pub use classic_actor_system_provider::ClassicActorSystemProvider;
pub use configuration_exception::ConfigurationException;
pub use custom_router_config::CustomRouterConfig;
pub use debug_settings::DebugSettings;
pub(crate) use diagnostic_actor_adapter::DiagnosticActorAdapter;
pub use diagnostic_actor_logging::DiagnosticActorLogging;
pub use dropped::Dropped;
pub use from_config::FromConfig;
pub use function_ref::FunctionRef;
pub use group_router_config::GroupRouterConfig;
pub use identify::Identify;
pub use illegal_state_exception::IllegalStateException;
pub use invalid_actor_name_exception::InvalidActorNameException;
pub use invalid_message_exception::InvalidMessageException;
pub use kill::Kill;
pub use logging_settings::LoggingSettings;
pub use not_influence_receive_timeout::NotInfluenceReceiveTimeout;
pub use poison_pill::PoisonPill;
pub use pool_kind::PoolKind;
pub use props::Props;
pub use provider_selection::ProviderSelection;
pub use provider_selection::CLUSTER_PROVIDER_FQCN;
pub use provider_selection::LOCAL_PROVIDER_FQCN;
pub use provider_selection::REMOTE_PROVIDER_FQCN;
pub use receive::Receive;
pub use receive_timeout::ReceiveTimeout;
pub use receive_timeout_setting::ReceiveTimeoutSetting;
pub(crate) use receive_timeout_state::ReceiveTimeoutState;
pub use router_config::RouterConfig;
pub(crate) use scheduler_settings::check_max_delay;
pub use scheduler_settings::scheduler_check_max_delay;
pub use scheduler_settings::SchedulerSettings;
pub(crate) use shared_trampoline::SharedTrampoline;
pub use stash_overflow_exception::StashOverflowException;
pub use status::Status;
pub use terminated::Terminated;
pub use unhandled_message::UnhandledMessage;
pub use unsupported_operation_exception::UnsupportedOperationException;
pub(crate) use watch_notice::WatchNotice;

use crate::kernel::actor::dispatch_settings::MailboxRequirement;
use crate::kernel::actor::supervision::{ActorError, FailureCause, SupervisorStrategy};
use crate::kernel::message::Message;

/// The behaviour that an actor shows when a message reaches it.
///
/// Mirrors `org.apache.pekko.actor.Actor.receive`, which Pekko invokes through
/// a partial function. The port makes it a method so that the executor can call
/// it with the actor's context lent out for the duration of the call.
///
/// An actor must be `Send`: which thread runs it is the dispatcher's
/// choice, not the actor's (stage 1 of #234).
///
/// The lifecycle hooks mirror `Actor.preStart`, `Actor.postStop`,
/// `Actor.preRestart`, and `Actor.postRestart`. Pekko's defaults are kept:
/// `pre_restart` unwatches every child and then stops it, runs `post_stop`, unless
/// an actor overrides it, and `post_restart` runs `pre_start` unless an actor
/// overrides it.
/// The token that keeps [`Actor::initialize_before_install`] an
/// internal entry of the kernel.
///
/// The type is private to the crate, so code outside the crate can
/// neither obtain one nor name it: it cannot call the hook, and it
/// cannot override the hook either, as writing the method's signature
/// needs the token's type. The cell that restarts an actor is the only
/// caller, and it hands a token to the candidate it has just built.
#[cfg(feature = "test-support")]
use alloc::boxed::Box;
#[cfg(feature = "test-support")]
use core::any::Any;
pub(crate) struct BeforeInstallToken {
  _private: (),
}

impl BeforeInstallToken {
  /// Returns a token for the restart that is about to install its
  /// candidate.
  pub(crate) fn new() -> Self {
    Self { _private: () }
  }
}

/// The token that keeps [`Actor::enter_delivery`] and
/// [`Actor::leave_delivery`] internal entries of the kernel.
///
/// Like [`BeforeInstallToken`], the type is private to the crate, so code
/// outside the crate can neither call these hooks nor override them. The cell
/// that hands a message to the behaviour is the only caller.
pub(crate) struct DeliveryToken {
  _private: (),
}

impl DeliveryToken {
  /// Returns a token for the delivery that is about to start or has ended.
  pub(crate) fn new() -> Self {
    Self { _private: () }
  }
}

pub trait Actor: Send {
  /// Declares which queue capability this actor type needs.
  ///
  /// The system reads the declaration from the [`Props`](crate::kernel::actor::Props)
  /// recipe before creating an actor instance. Actors that require deque
  /// semantics for stashing can return [`MailboxRequirement::Deque`].
  fn mailbox_requirement() -> Option<MailboxRequirement>
  where
    Self: Sized,
  {
    None
  }

  /// Handles one message.
  ///
  /// Returning `Err(error)` enters the same supervision funnel as a caught
  /// panic in `std`, and works identically in `no_std`.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError>;

  /// Reports whether the kernel should keep extra clones of the current
  /// [`Message`] while [`receive`](Self::receive) runs (for classic `stash()`
  /// and `pre_restart`'s `Option<&Message>`).
  ///
  /// Classic actors return `true` (the default). Adapters that consume raw
  /// messages by value via [`Message::try_into_inner`] and do not use classic
  /// `stash()` or `pre_restart`'s message reference return `false` so a
  /// uniquely sent message arrives with sole ownership.
  fn retains_message_during_receive(&self) -> bool {
    true
  }

  /// Runs after the actor has been started and before its first message.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.preStart`, which does nothing by
  /// default. The context is lent so an actor may `change_behavior` here, which
  /// is what `context.become` in a Pekko constructor does: the behaviour is
  /// active before the first message arrives. The context's `sender()` is
  /// dead letters: the hook runs inside a system message, so there is no
  /// current message.
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    Ok(())
  }

  /// Runs after the actor has stopped.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.postStop`, which does nothing by
  /// default.
  fn post_stop(&mut self) -> Result<(), ActorError> {
    Ok(())
  }

  /// Runs after the actor has stopped, with the actor's context lent out.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.postStop` as the stop path calls it,
  /// but carries the context so a behaviour can reach `sender()`, which the
  /// original's `postStop` reads. The port's [`Actor::post_stop`] has no
  /// context, so this hook is the one the stop path runs; it defaults to
  /// [`Actor::post_stop`], and a behaviour that only overrides `post_stop`
  /// keeps working. During a failure stop, the context carries the sender of
  /// the failing message. During an ordinary stop, and when the actor stops
  /// while its restart waits for children, it carries dead letters.
  /// When the default `pre_restart` calls this hook, it passes its own context.
  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.post_stop()
  }

  /// Runs on the old instance before it is replaced by a restart.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.preRestart`. Pekko's default
  /// unwatches every child and then stops it, and then runs `postStop`; the
  /// unwatching is what keeps the old children's `Terminated` notices from
  /// reaching the restarted instance. The `reason` is the [`FailureCause`]
  /// that triggered the restart, the same value the parent's decider received.
  /// The `message` is the message whose handling failed, or `None` when no
  /// message is at fault, as in Pekko's `preRestart(reason, message: Option[Any])`.
  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    for child in context.children() {
      context.unwatch(&child);
      context.stop(&child);
    }
    self.post_stop_with_context(context)
  }

  /// Runs on the new instance after a restart re-created the actor.
  ///
  /// Mirrors `org.apache.pekko.actor.Actor.postRestart(reason)`, whose
  /// default runs `preStart`. The `reason` is the cause the restart answered,
  /// the same value the parent's decider received for the failure. The
  /// context's `sender()` is dead letters, as in `pre_start`.
  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.pre_start(context)
  }

  /// Initializes a candidate instance before a restart installs it in
  /// the cell.
  ///
  /// The executor calls this on the instance a restart has just built,
  /// before the cell holds it and before `post_restart` runs. Work a
  /// type must do before it can be installed, and whose effects must
  /// survive the discard of a candidate that fails later in its start,
  /// belongs here: when this hook fails, the candidate is dropped
  /// without its `post_stop`, the instance already in the cell stays
  /// installed, and the restart fails. The default does nothing, so
  /// the ordinary order stands: the instance is installed first and
  /// `post_restart` runs on it.
  ///
  /// The hook is an internal entry of the kernel, not a lifecycle hook
  /// actors override: its last parameter is a [`BeforeInstallToken`],
  /// a type private to the crate, so outside code can neither call
  /// the hook nor override it.
  #[allow(private_interfaces)]
  fn initialize_before_install(
    &mut self,
    _context: &mut ActorContext<'_>,
    _token: BeforeInstallToken,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  /// Runs before the behaviour handles `message`, whether the initial
  /// `receive` or a frame that `push_behavior` or `change_behavior` installed
  /// answers it.
  ///
  /// Mirrors the part of Pekko's `aroundReceive` that runs before
  /// `super.aroundReceive(receive, msg)`. The default does nothing.
  /// `DiagnosticActorLogging` uses it to install `mdc(msg)` on the actor's
  /// log. The hook is an internal entry of the kernel: its last parameter is
  /// a [`DeliveryToken`], a type private to the crate.
  #[allow(private_interfaces)]
  fn enter_delivery(
    &mut self,
    _context: &mut ActorContext<'_>,
    _message: &Message,
    _token: DeliveryToken,
  ) -> Result<(), ActorError> {
    Ok(())
  }

  /// Runs after the behaviour has handled a message, also when the delivery
  /// failed.
  ///
  /// Mirrors the `finally` of Pekko's `aroundReceive`: it runs on a normal
  /// return, after a panic the failure catcher stopped, and after
  /// [`Actor::enter_delivery`] itself panicked. The default does nothing.
  /// The hook is an internal entry of the kernel, like
  /// [`Actor::enter_delivery`].
  #[allow(private_interfaces)]
  fn leave_delivery(&mut self, _token: DeliveryToken) {}

  /// Returns the strategy this actor applies to the children it starts.
  ///
  /// Mirrors `Actor.supervisorStrategy`, which a Pekko actor overrides to
  /// choose how it treats a failing child. The executor reads it right after it
  /// builds the instance from the recipe and before `pre_start` runs, so an
  /// override must build its strategy from the fields the recipe set, not from
  /// state `pre_start` installs. The default is
  /// `SupervisorStrategy.default_strategy`.
  ///
  /// Children created without an explicit strategy inherit this strategy.
  /// For a child created with an explicit strategy, that strategy alone
  /// decides when this actor has a recorded parent. For an actor created
  /// at the top level by the system, see the order of strategies on
  /// [`ActorContext::actor_of_with_strategy`]. This hook governs children;
  /// this actor's own failure is decided by its supervisor.
  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::default_strategy()
  }

  /// Returns a copy of this actor's state that a test reads through
  /// `TestActorRef::underlying_snapshot`. The default has none.
  ///
  /// Mirrors the fields a test reads off Pekko's `underlyingActor`: the
  /// port does not hand out the actor itself, so an actor that wants a
  /// test to read its state publishes a copy here. The executor calls
  /// this when it processes a test's probe, in mailbox order, so the
  /// copy is the state of that moment. This method exists only under
  /// the `test-support` feature, so the default build's trait carries
  /// no such promise.
  #[cfg(feature = "test-support")]
  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    None
  }
}
