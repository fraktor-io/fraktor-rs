// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A recipe that creates one actor.

use alloc::{boxed::Box, collections::BTreeSet, string::String};

use crate::kernel::actor::dispatch_settings::MailboxRequirement;
use crate::kernel::actor::error::ConfigurationError;
use crate::kernel::actor::logging::ActorLogClass;
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::DiagnosticActorAdapter;
use crate::kernel::actor::DiagnosticActorLogging;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "props_test.rs"]
mod tests;

use fraktor_actor_domain::actor::DeploySetting;

use crate::kernel::actor::deploy::{Deploy, DeployedRouter, DeploymentSection, Scope};
use crate::kernel::actor::supervision::{self, ActorKind};
use crate::kernel::routing::router_config::CustomRouterConfig;
use crate::kernel::routing::router_config::FromConfig;
use crate::kernel::routing::router_config::GroupRouterConfig;
use crate::kernel::routing::router_config::RouterConfig;

type BuildActor = dyn Fn(&mut ActorContext<'_>) -> Box<dyn Actor> + Send + Sync;

/// What builds the actor of a recipe.
#[derive(Clone)]
enum ActorFactory {
  Given(Arc<BuildActor>),
  /// Builds the actor of [`Props::empty`]. A cell that stops gets such a recipe
  /// in place of its own, so making one must not allocate. Pekko's cells share
  /// one object for that (`ActorCell.terminatedProps`, `ActorCell.scala:387,743`).
  Empty,
}

impl ActorFactory {
  fn given<F>(build: F) -> Self
  where
    F: Fn(&mut ActorContext<'_>) -> Box<dyn Actor> + Send + Sync + 'static,
  {
    Self::Given(Arc::from(Box::new(build) as Box<BuildActor>))
  }

  fn build(&self, context: &mut ActorContext<'_>) -> Box<dyn Actor> {
    match self {
      | Self::Given(build) => build(context),
      | Self::Empty => Box::new(EmptyActor),
    }
  }
}

/// Built-in static mailbox identifier stored inline in `Props` padding bytes so
/// default typed props allocate no `Arc<str>` and add zero bytes to `Props`.
#[derive(Clone, Copy)]
enum BuiltinMailbox {
  None,
  TypedDefault,
}

impl BuiltinMailbox {
  const TYPED_DEFAULT_ID: &str = "pekko.actor.typed.default-mailbox";

  const fn as_str(self) -> Option<&'static str> {
    match self {
      | Self::None => None,
      | Self::TypedDefault => Some(Self::TYPED_DEFAULT_ID),
    }
  }
}

/// Built-in static dispatcher identifier stored inline in `Props` padding bytes.
#[derive(Clone, Copy)]
enum BuiltinDispatcher {
  None,
  SameAsParent,
}

impl BuiltinDispatcher {
  const SAME_AS_PARENT_ID: &str = "..";

  const fn as_str(self) -> Option<&'static str> {
    match self {
      | Self::None => None,
      | Self::SameAsParent => Some(Self::SAME_AS_PARENT_ID),
    }
  }
}

/// A recipe that creates an actor when the system is asked to start it.
///
/// Mirrors `org.apache.pekko.actor.Props`, which packages a factory, the actor
/// class, and its arguments. The factory captures its arguments and the recipe
/// records the actor type's mailbox requirement. A supervisor can reuse the
/// recipe to build a fresh actor when a child fails.
///
/// A recipe travels as a message, because a test supervisor answers an `ask`
/// with the recipe for the child it creates. A `Message` must be `Send + Sync`,
/// so the recipe must be too.
pub struct Props {
  factory: ActorFactory,
  actor_log_class: ActorLogClass,
  actor_kind: ActorKind,
  has_delivery_hooks: bool,
  builtin_dispatcher: BuiltinDispatcher,
  builtin_mailbox: BuiltinMailbox,
  mailbox_requirement: Option<Arc<MailboxRequirement>>,
  dispatcher: Option<Arc<str>>,
  mailbox: Option<Arc<str>>,
  router: DeployedRouter,
  deploy_path: Option<Arc<str>>,
  scope: DeploySetting<Arc<dyn Scope>>,
  section: Option<Arc<DeploymentSection>>,
  tags: BTreeSet<String>,
}

/// The actor that [`Props::empty`] builds.
///
/// Mirrors `Props.EmptyActor`, whose `receive` is `Actor.emptyBehavior`: it
/// covers no message. The port has no partial function to fall through, so the
/// actor reports each message it is given through
/// [`ActorContext::unhandled`](crate::kernel::actor::ActorContext::unhandled).
struct EmptyActor;

impl Actor for EmptyActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), supervision::ActorError> {
    context.unhandled(message);
    Ok(())
  }
}

impl Props {
  /// Creates a recipe for an actor that handles no message.
  ///
  /// Mirrors `Props.empty`, which is `Props[EmptyActor]()` over
  /// `Actor.emptyBehavior`. Every message that reaches the actor is reported
  /// through [`ActorContext::unhandled`], so an actor built from this recipe
  /// answers nothing and reports each message it is sent.
  ///
  /// Do not make this actor a subscriber of
  /// [`UnhandledMessage`](crate::kernel::actor::UnhandledMessage) or of every
  /// event: it treats the report it receives as another message it does not
  /// handle and reports that in turn, so the stream never goes idle. Pekko
  /// behaves the same way, because `aroundReceive` calls `unhandled` for a
  /// message `emptyBehavior` does not match. A subscriber that watches
  /// unhandled messages must handle or ignore them.
  pub fn empty() -> Self {
    Self::built_by::<EmptyActor>(ActorFactory::Empty)
  }

  /// Creates a recipe from a factory.
  ///
  /// The factory is wrapped so that a recipe can travel as a message and be
  /// cloned, which a shared `Arc` gives for free. A recipe inherits the
  /// `Send + Sync` bound of `Message`, so the factory must satisfy it: a
  /// recipe that crosses a shard boundary is created on the receiving thread.
  ///
  /// The factory cannot borrow the actor that makes the recipe, as Pekko
  /// refuses a creator that closes over its enclosing instance
  /// (`Props.create` with a non-static anonymous `Creator`). A child's recipe
  /// moves what it needs instead:
  ///
  /// ```
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child(usize);
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// struct Parent {
  ///   greeting: String,
  /// }
  /// impl Parent {
  ///   fn child_props(&self) -> Props {
  ///     let length = self.greeting.len();
  ///     Props::new(move || Child(length))
  ///   }
  /// }
  /// # Parent { greeting: String::from("hello") }.child_props();
  /// ```
  ///
  /// A factory that borrows the parent does not compile:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child(usize);
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// struct Parent {
  ///   greeting: String,
  /// }
  /// impl Parent {
  ///   fn child_props(&self) -> Props {
  ///     Props::new(|| Child(self.greeting.len()))
  ///   }
  /// }
  /// ```
  ///
  /// The factory makes one concrete actor type, as Pekko refuses an abstract
  /// actor class. A factory of an unsized actor does not compile:
  ///
  /// ```compile_fail
  /// # use fraktor_actor_port::ExecutionHost;
  /// # struct Host;
  /// # impl ExecutionHost for Host {
  /// #   fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn core::any::Any + Send>> {
  /// #     body();
  /// #     Ok(())
  /// #   }
  /// #   fn resume(&self, _payload: Box<dyn core::any::Any + Send>) -> ! {
  /// #     panic!("resumed")
  /// #   }
  /// #   fn context_id(&self) -> Option<usize> {
  /// #     None
  /// #   }
  /// #
  /// #   fn random_u64(&self) -> u64 {
  /// #     0x5eed
  /// #   }
  /// # }
  /// # fraktor_actor_port::define_execution_host!(Host);
  /// use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
  /// use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
  /// use fraktor_actor_kernel::kernel::message::Message;
  ///
  /// struct Child;
  /// impl Actor for Child {
  ///   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
  ///     Ok(())
  ///   }
  /// }
  ///
  /// Props::new(|| -> Box<dyn Actor> { Box::new(Child) });
  /// ```
  pub fn new<F, A>(factory: F) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::with_context(move |_context| factory())
  }

  /// Creates a recipe from a factory that receives this actor's [`ActorContext`]
  /// during construction.
  ///
  /// Mirrors Pekko's `ActorCell.newActor`, which binds the actor's `context`
  /// before invoking the actor constructor so construction may spawn children
  /// with [`ActorContext::actor_of`], watch actors, or replace the initial
  /// behaviour before `pre_start` runs. If the initial factory call panics,
  /// supervision handles the initialization failure before `pre_start` runs.
  pub fn with_context<F, A>(factory: F) -> Self
  where
    F: Fn(&mut ActorContext<'_>) -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    Self::built_by::<A>(ActorFactory::given(move |context| Box::new(factory(context))))
  }

  fn built_by<A: Actor + 'static>(factory: ActorFactory) -> Self {
    Self {
      factory,
      actor_log_class: ActorLogClass::of::<A>(),
      actor_kind: ActorKind::Classic,
      has_delivery_hooks: false,
      builtin_dispatcher: BuiltinDispatcher::None,
      builtin_mailbox: BuiltinMailbox::None,
      mailbox_requirement: A::mailbox_requirement().map(Arc::new),
      dispatcher: None,
      mailbox: None,
      router: DeployedRouter::NoRouter,
      deploy_path: None,
      scope: DeploySetting::NotGiven,
      section: None,
      tags: BTreeSet::new(),
    }
  }

  /// Creates a recipe for an actor that mixes in `DiagnosticActorLogging`.
  ///
  /// Mirrors `Props[A]` for a class that extends `DiagnosticActorLogging`.
  /// Rust cannot override `aroundReceive` through a trait, so the recipe is
  /// where the actor states it: `factory` receives the actor's log, which the
  /// actor returns from [`DiagnosticActorLogging::log`]. The system binds the
  /// log to its event stream and the actor's path when the instance starts,
  /// and installs [`DiagnosticActorLogging::mdc`] of each message on it while
  /// the behaviour handles that message.
  pub fn diagnostic<F, A>(factory: F) -> Self
  where
    F: Fn(LogPublisher) -> A + Send + Sync + 'static,
    A: DiagnosticActorLogging + 'static,
  {
    let mut props = Self::new(move || DiagnosticActorAdapter::new(factory(LogPublisher::unbound())));
    props.actor_log_class = ActorLogClass::of::<A>();
    props.has_delivery_hooks = true;
    props
  }

  /// Records the name of the dispatcher the actor should run on.
  ///
  /// Mirrors `Props.withDispatcher(name)`. The goal that introduces the child
  /// name records states that the port keeps the name only: interpreting a
  /// configuration text and modelling a thread pool belong to a later goal.
  /// The name therefore travels with the recipe and is readable through
  /// [`Props::dispatcher`]. It is not inert, though: at spawn the
  /// executor resolves it against the system's
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings)
  /// and the resolved definition decides the actor's stash and mailbox
  /// capacities.
  pub fn with_dispatcher(mut self, name: &str) -> Self {
    if name == BuiltinDispatcher::SAME_AS_PARENT_ID {
      self.dispatcher = None;
      self.builtin_dispatcher = BuiltinDispatcher::SameAsParent;
    } else {
      self.dispatcher = Some(Arc::from(name));
      self.builtin_dispatcher = BuiltinDispatcher::None;
    }
    self
  }

  /// Returns the dispatcher name the recipe records, when one was set.
  ///
  /// Mirrors `Props.dispatcher`, narrowed to the name record this port keeps.
  pub fn dispatcher(&self) -> Option<&str> {
    self.dispatcher.as_deref().or_else(|| self.builtin_dispatcher.as_str())
  }

  /// Records the name of the mailbox the actor should use.
  ///
  /// Mirrors `Props.withMailbox(name)`. As with
  /// [`with_dispatcher`](Self::with_dispatcher), the port keeps the name
  /// only: the executor resolves it against the system's
  /// [`DispatchSettings`](crate::kernel::actor::dispatch_settings::DispatchSettings) when
  /// the actor is spawned. Naming a mailbox selects that mailbox's
  /// definition for mailbox capacity. A bounded built-in mailbox inherits
  /// capacity from `default-mailbox` when its own capacity is unset. The stash
  /// capacity can fall back to the dispatcher's definition.
  /// A router uses this mailbox for its head and, for a pool, its routees.
  pub fn with_mailbox(mut self, name: &str) -> Self {
    if name == BuiltinMailbox::TYPED_DEFAULT_ID {
      self.mailbox = None;
      self.builtin_mailbox = BuiltinMailbox::TypedDefault;
    } else {
      self.mailbox = Some(Arc::from(name));
      self.builtin_mailbox = BuiltinMailbox::None;
    }
    self
  }

  /// Returns the mailbox name the recipe records, when one was set.
  ///
  /// Mirrors `Props.mailbox`, narrowed to the name record this port keeps.
  pub fn mailbox(&self) -> Option<&str> {
    self.mailbox.as_deref().or_else(|| self.builtin_mailbox.as_str())
  }

  /// Records the actor tags attached to this recipe's deployment.
  ///
  /// Mirrors `Props.withActorTags(tags)`.
  #[must_use]
  pub fn with_tags(mut self, tags: BTreeSet<String>) -> Self {
    self.tags = tags;
    self
  }

  /// Returns the actor tags recorded on this recipe's deployment.
  #[must_use]
  pub fn tags(&self) -> &BTreeSet<String> {
    &self.tags
  }

  pub(crate) fn mailbox_requirement(&self) -> Option<&MailboxRequirement> {
    self.mailbox_requirement.as_deref()
  }

  /// Records the router this recipe's actor would head.
  ///
  /// Mirrors `Props.withRouter(router)`. A supported pool creates a router
  /// head and uses this recipe to create its child routees.
  pub fn with_router(mut self, router: RouterConfig) -> Self {
    self.router = DeployedRouter::PoolConfig(router);
    self
  }

  /// Returns the router the recipe records, when one was set.
  ///
  /// Mirrors `Props.routerConfig` narrowed to the record this port
  /// keeps.
  pub fn router(&self) -> Option<&RouterConfig> {
    match &self.router {
      | DeployedRouter::PoolConfig(router) => Some(router),
      | _ => None,
    }
  }

  /// Records the group router this recipe's actor heads, clearing any pool
  /// router configuration previously set on this recipe.
  ///
  /// Mirrors `Props.withRouter(group)`.
  pub fn with_group_router(mut self, router: GroupRouterConfig) -> Self {
    self.router = DeployedRouter::GroupConfig(router);
    self
  }

  /// Returns the group router the recipe records, when one was set.
  pub fn group_router(&self) -> Option<&GroupRouterConfig> {
    match &self.router {
      | DeployedRouter::GroupConfig(router) => Some(router),
      | _ => None,
    }
  }

  /// Records that this recipe's actor heads the router the deployment
  /// section of its path names, clearing any pool or group router
  /// previously set on this recipe.
  ///
  /// Mirrors `Props.withRouter(FromConfig)`, which `FromConfig.props`
  /// builds.
  pub fn with_from_config(mut self, from_config: FromConfig) -> Self {
    self.router = DeployedRouter::FromConfig(from_config);
    self
  }

  pub(crate) fn router_from_config(&self) -> Option<&FromConfig> {
    match &self.router {
      | DeployedRouter::FromConfig(from_config) => Some(from_config),
      | _ => None,
    }
  }

  pub(crate) fn custom_router(&self) -> Option<&Arc<dyn CustomRouterConfig>> {
    match &self.router {
      | DeployedRouter::Custom(router) => Some(router),
      | _ => None,
    }
  }

  /// The router this recipe carries, in the code shape.
  pub(crate) fn deployed_router(&self) -> &DeployedRouter {
    &self.router
  }

  /// Records `router` as this recipe's router, in the code shape.
  pub(crate) fn with_deployed_router(mut self, router: DeployedRouter) -> Self {
    self.router = match router {
      | read @ (DeployedRouter::Pool { .. } | DeployedRouter::Group { .. }) => read.in_code(),
      | built => built,
    };
    self
  }

  /// Returns the deployment this recipe carries.
  ///
  /// Mirrors `Props.deploy` (`Props.scala:123`): the path, configuration,
  /// router, scope, dispatcher and mailbox that [`with_deploy`](Self::with_deploy),
  /// [`with_router`](Self::with_router), [`with_dispatcher`](Self::with_dispatcher)
  /// and [`with_mailbox`](Self::with_mailbox) left. A dispatcher or mailbox
  /// this recipe does not name is empty, the original's `NoDispatcherGiven`
  /// and `NoMailboxGiven`; the configuration of a recipe no deployment was
  /// given to is [`DeploymentSection::empty`].
  #[must_use]
  pub fn deploy(&self) -> Deploy {
    Deploy {
      path: self.deploy_path.as_deref().map(String::from).unwrap_or_default(),
      section: self.deploy_section(),
      router: self.router.clone(),
      scope: self.scope.clone(),
      dispatcher: self.dispatcher_setting().name(),
      mailbox: self.mailbox_setting().name(),
      tags: self.tags.clone(),
    }
  }

  /// The dispatcher name this recipe records, as a deployment setting.
  pub(crate) fn dispatcher_setting(&self) -> DeploySetting<String> {
    self.dispatcher().map_or(DeploySetting::NotGiven, |name| DeploySetting::Given(String::from(name)))
  }

  /// The mailbox name this recipe records, as a deployment setting.
  pub(crate) fn mailbox_setting(&self) -> DeploySetting<String> {
    self.mailbox().map_or(DeploySetting::NotGiven, |name| DeploySetting::Given(String::from(name)))
  }

  pub(crate) fn deploy_section(&self) -> DeploymentSection {
    self.section.as_deref().cloned().unwrap_or_else(DeploymentSection::empty)
  }

  /// Records the path, scope and configuration of a deployment layered over
  /// this recipe.
  pub(crate) fn with_placement(
    mut self,
    path: &str,
    scope: DeploySetting<Arc<dyn Scope>>,
    section: DeploymentSection,
  ) -> Self {
    self.deploy_path = (!path.is_empty()).then(|| Arc::from(path));
    self.scope = scope;
    self.section = Some(Arc::new(section));
    self
  }

  pub(crate) const fn scope(&self) -> &DeploySetting<Arc<dyn Scope>> {
    &self.scope
  }

  /// Layers `deploy` over this recipe's deployment.
  ///
  /// Mirrors `Props.withDeploy(d)`, which is `d.withFallback(props.deploy)`
  /// (`Props.scala:203`, `Deployer.scala:109-117`):
  ///
  /// - The router `deploy` names falls back to this recipe's router as
  ///   `RouterConfig.withFallback` does: `NoRouter` keeps this recipe's
  ///   router; a pool takes the supervisor strategy and the resizer it leaves
  ///   unset from this recipe's pool or `FromConfig` (a balancing pool only
  ///   the strategy); a consistent-hashing router takes the hash mapping of
  ///   the same kind; `FromConfig`, a group and a user's router replace it.
  /// - The resulting deployment has no tags, even if either input had tags.
  /// - The path is `deploy`'s, and the configuration takes each key from
  ///   `deploy` when it holds it ([`DeploymentSection::with_fallback`]).
  /// - The scope is what `deploy`'s scope makes of this recipe's
  ///   ([`Scope::with_fallback`]), and this recipe's when `deploy` gives none.
  /// - A dispatcher or mailbox `deploy` names replaces this recipe's; an
  ///   empty one keeps it.
  ///
  /// At the spawn, the deployment section of the actor's path is layered
  /// over the result in turn, so the section still wins.
  ///
  /// # Errors
  ///
  /// Returns [`ConfigurationError`] when `deploy` names a consistent-hashing router and this recipe's
  /// router is neither `NoRouter`, `FromConfig` nor the same consistent-hashing
  /// kind, as `ConsistentHashingPool.withFallback` and `ConsistentHashingGroup.withFallback`
  /// throw `IllegalArgumentException` (`ConsistentHashing.scala:357-361, 427-431`).
  pub fn with_deploy(self, deploy: &Deploy) -> Result<Self, ConfigurationError> {
    deploy.layered_over(self)
  }

  /// Replaces this recipe's deployment by `deploy`: nothing of the old one is left, not even where `deploy`
  /// gives no value, and `deploy` is taken as it is: its scope is not asked for a fallback
  /// ([`Scope::with_fallback`]). What the recipe makes stays.
  ///
  /// Mirrors `Props(deploy, clazz, args)` with the class and the arguments of this recipe (`Props.scala:117`),
  /// as `DaemonMsgCreateSerializer.scala:222` builds the recipe that a peer sent.
  /// [`with_deploy`](Self::with_deploy) layers the two instead.
  #[must_use]
  pub fn with_replaced_deploy(mut self, deploy: &Deploy) -> Self {
    self.dispatcher = None;
    self.builtin_dispatcher = BuiltinDispatcher::None;
    if let Some(name) = deploy.dispatcher.clone().name().given() {
      self = self.with_dispatcher(name.as_str());
    }
    self.mailbox = None;
    self.builtin_mailbox = BuiltinMailbox::None;
    if let Some(name) = deploy.mailbox.clone().name().given() {
      self = self.with_mailbox(name.as_str());
    }
    self
      .with_deployed_router(deploy.router.clone())
      .with_placement(&deploy.path, deploy.scope.clone(), deploy.section.clone())
      .with_tags(deploy.tags.clone())
  }

  /// Returns whether the recipe records a router of any kind: a pool, a
  /// group, a user's router, or one taken from the deployment.
  ///
  /// Mirrors `props.routerConfig != NoRouter`, the test that sends a
  /// creation down the router branch of `LocalActorRefProvider.actorOf`.
  pub(crate) fn has_router(&self) -> bool {
    !matches!(self.router, DeployedRouter::NoRouter)
  }

  /// Builds head props with the original mailbox and the head's dispatcher.
  pub(crate) fn for_router_head<F, A>(&self, dispatcher: &str, factory: F) -> Self
  where
    F: Fn() -> A + Send + Sync + 'static,
    A: Actor + 'static,
  {
    let mut head = Self::new(factory).with_dispatcher(dispatcher);
    head.builtin_mailbox = self.builtin_mailbox;
    head.mailbox.clone_from(&self.mailbox);
    head.deploy_path.clone_from(&self.deploy_path);
    head.scope.clone_from(&self.scope);
    head.section.clone_from(&self.section);
    head.tags.clone_from(&self.tags);
    head
  }

  /// Returns this router head's recipe, which panics as Pekko's
  /// `RouterActor` constructor throws in a plain `ActorCell` once `failed`
  /// holds: a head whose queue threw is started by `initWithFailure` as a
  /// plain cell (`routing/RoutedActorCell.scala:158-162`), so every later
  /// build of it fails instead of running a head without routees.
  pub(crate) fn failing_router_head_when(mut self, failed: impl Fn() -> bool + Send + Sync + 'static) -> Self {
    let factory = self.factory.clone();
    self.factory = ActorFactory::given(move |context| {
      assert!(
        !failed(),
        "Router actor can only be used in RoutedActorRef, not in class org.apache.pekko.actor.ActorCell"
      );
      factory.build(context)
    });
    self
  }

  /// Marks the [`ActorKind`] produced by this recipe.
  #[must_use]
  pub const fn with_actor_kind(mut self, actor_kind: ActorKind) -> Self {
    self.actor_kind = actor_kind;
    self
  }

  /// Returns the [`ActorKind`] produced by this recipe.
  #[must_use]
  pub const fn actor_kind(&self) -> ActorKind {
    self.actor_kind
  }

  /// Returns a copy of this recipe with any router configuration removed, for
  /// spawning individual routees under a router head.
  pub(crate) fn without_router(&self) -> Self {
    Self {
      factory: self.factory.clone(),
      actor_log_class: self.actor_log_class,
      actor_kind: self.actor_kind,
      has_delivery_hooks: self.has_delivery_hooks,
      builtin_dispatcher: self.builtin_dispatcher,
      builtin_mailbox: self.builtin_mailbox,
      mailbox_requirement: self.mailbox_requirement.clone(),
      dispatcher: self.dispatcher.clone(),
      mailbox: self.mailbox.clone(),
      router: DeployedRouter::NoRouter,
      deploy_path: self.deploy_path.clone(),
      scope: self.scope.clone(),
      section: self.section.clone(),
      tags: self.tags.clone(),
    }
  }

  pub(crate) fn create_actor(&self, context: &mut ActorContext<'_>) -> Box<dyn Actor> {
    self.factory.build(context)
  }

  pub(crate) fn actor_log_class(&self) -> ActorLogClass {
    self.actor_log_class
  }

  /// Returns whether instances built from this recipe override
  /// `Actor::enter_delivery` / `Actor::leave_delivery` (`Props::diagnostic`).
  pub(crate) const fn has_delivery_hooks(&self) -> bool {
    self.has_delivery_hooks
  }
}

impl Clone for Props {
  fn clone(&self) -> Self {
    Self {
      factory: self.factory.clone(),
      actor_log_class: self.actor_log_class,
      actor_kind: self.actor_kind,
      has_delivery_hooks: self.has_delivery_hooks,
      builtin_dispatcher: self.builtin_dispatcher,
      builtin_mailbox: self.builtin_mailbox,
      mailbox_requirement: self.mailbox_requirement.clone(),
      dispatcher: self.dispatcher.clone(),
      mailbox: self.mailbox.clone(),
      router: self.router.clone(),
      deploy_path: self.deploy_path.clone(),
      scope: self.scope.clone(),
      section: self.section.clone(),
      tags: self.tags.clone(),
    }
  }
}
