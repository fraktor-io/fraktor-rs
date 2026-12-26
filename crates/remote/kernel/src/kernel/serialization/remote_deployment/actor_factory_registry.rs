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

//! The actor classes that a node can create for a peer.

use alloc::{boxed::Box, collections::BTreeMap, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{actor::Props, message::Message, sync::Arc};

use super::{RemoteDeploymentError, RemoteProps};

type Factory = dyn Fn(&[Message]) -> Option<Props> + Send + Sync;

/// Finds the recipe of an actor by the name of its class.
///
/// Pekko loads the class that a peer names and looks for a constructor by reflection
/// (`DaemonMsgCreateSerializer.scala:184, 222`). Here a class exists for remote deployment only once a
/// factory is registered under its name, on the node that sends the deployment and on the one that
/// carries it out. The name crosses the wire as it is, so against a Pekko node it is the JVM name of
/// the class.
///
/// ```
/// # use fraktor_actor_kernel::kernel::{
/// #   actor::{supervision::ActorError, Actor, ActorContext, Props},
/// #   message::Message,
/// # };
/// use fraktor_remote_kernel::kernel::serialization::remote_deployment::{ActorFactoryRegistry, RemoteDeploymentError};
/// # struct Greeter(String);
/// # impl Actor for Greeter {
/// #   fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
/// #     Ok(())
/// #   }
/// # }
///
/// fn factories() -> Result<ActorFactoryRegistry, RemoteDeploymentError> {
///   let mut factories = ActorFactoryRegistry::new();
///   factories.register("sample.Greeter", |args| {
///     let [greeting] = args else { return None };
///     let greeting = greeting.downcast_ref::<String>()?.clone();
///     Some(Props::new(move || Greeter(greeting.clone())))
///   })?;
///   Ok(factories)
/// }
/// ```
#[derive(Clone, Default)]
pub struct ActorFactoryRegistry {
  factories: BTreeMap<String, Arc<Factory>>,
}

impl ActorFactoryRegistry {
  /// A registry without classes: every deployment is refused.
  #[must_use]
  pub const fn new() -> Self {
    Self { factories: BTreeMap::new() }
  }

  /// Registers how to create the class `class_name` from its constructor arguments. The factory gives
  /// nothing for arguments that it does not take.
  ///
  /// # Errors
  ///
  /// [`RemoteDeploymentError::AlreadyRegistered`] when the name is taken; the first factory stays.
  pub fn register(
    &mut self,
    class_name: impl Into<String>,
    factory: impl Fn(&[Message]) -> Option<Props> + Send + Sync + 'static,
  ) -> Result<(), RemoteDeploymentError> {
    let class_name = class_name.into();
    if self.is_registered(&class_name) {
      return Err(RemoteDeploymentError::AlreadyRegistered { class_name });
    }
    let factory: Box<Factory> = Box::new(factory);
    self.factories.insert(class_name, Arc::from(factory));
    Ok(())
  }

  /// Whether a factory has this name.
  #[must_use]
  pub fn is_registered(&self, class_name: &str) -> bool {
    self.factories.contains_key(class_name)
  }

  /// Creates the recipe of `class_name` for `args`, as `Props(actorClass, args)` does.
  ///
  /// # Errors
  ///
  /// [`RemoteDeploymentError::NotRegistered`] without a factory of this name, and
  /// [`RemoteDeploymentError::UnsuitableArguments`] when the factory does not take `args`.
  pub fn props(&self, class_name: &str, args: Vec<Message>) -> Result<RemoteProps, RemoteDeploymentError> {
    let Some(factory) = self.factories.get(class_name) else {
      return Err(RemoteDeploymentError::NotRegistered { class_name: String::from(class_name) });
    };
    match factory(&args) {
      | Some(props) => Ok(RemoteProps::new(String::from(class_name), args, props)),
      | None => {
        Err(RemoteDeploymentError::UnsuitableArguments { class_name: String::from(class_name), count: args.len() })
      },
    }
  }
}
