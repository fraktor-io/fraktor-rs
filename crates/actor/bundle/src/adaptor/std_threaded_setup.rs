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

//! The setup of a system whose actors run on the standard library's threads.

use std::sync::Arc;

use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};

use super::std_dispatcher_prerequisites::std_dispatcher_prerequisites;

/// Pekko v2.0.0's `default-dispatcher.throughput` (`reference.conf`).
const DEFAULT_THROUGHPUT: Throughput = Throughput::new(5);

/// Returns a setup that runs the actors of the default dispatcher on several
/// threads, as Pekko v2.0.0 does without any configuration.
///
/// It holds [`std_dispatcher_prerequisites`] and registers
/// [`ForkJoinExecutorFactory::default_dispatcher`] for
/// [`DEFAULT_DISPATCHER_ID`] with a throughput of 5. A system created without
/// it runs those actors on the thread that drives it.
///
/// # When to use it
///
/// It suits a program where many actors have work at the same time. The thread
/// that drives the system suits a test that needs one fixed order, and a
/// program whose actors only ever take turns.
///
/// # What changes for the program
///
/// - Actors run at the same time. One actor still handles one message at a
///   time, and messages from one sender to one receiver stay in order. The
///   order between different actors is not fixed.
/// - Nothing has to drive the system, and `run_until_idle` does not wait for
///   these actors. Wait for the future of `when_terminated` instead. Dropping
///   the system starts its end, so keep it until then.
///
/// ```
/// use std::{sync::Arc, time::Duration};
///
/// use fraktor_actor::adaptor::{std_threaded_setup, ChannelBoundary};
/// use fraktor_actor_kernel::kernel::{
///   actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
///   message::Message,
/// };
///
/// struct Greeter;
///
/// impl Actor for Greeter {
///   fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
///     if let Some(name) = message.downcast_ref::<&str>() {
///       println!("Hello, {name}!");
///       context.system().terminate();
///     }
///     Ok(())
///   }
/// }
///
/// let mut system = ActorSystem::with_setup("hello", Arc::new(ChannelBoundary::new()), std_threaded_setup());
/// let greeter = system.actor_of(Props::new(|| Greeter));
/// greeter.tell("fraktor", system.dead_letters());
/// system.when_terminated().await_result(Duration::from_secs(10)).expect("the system ends normally");
/// ```
///
/// # Adding dispatchers
///
/// A setup holds one [`Dispatchers`]. Adding another with `with_setup`
/// replaces this one, and the actors go back to the thread that drives the
/// system. Extend the one of this setup instead:
///
/// ```
/// use std::{num::NonZeroUsize, sync::Arc};
///
/// use fraktor_actor::adaptor::std_threaded_setup;
/// use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
/// use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput};
///
/// let setup = std_threaded_setup();
/// let dispatchers = setup.get::<Dispatchers>().cloned().expect("the setup registers the default dispatcher");
/// let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
/// let setup = setup.with_setup(dispatchers.with_executor("reports", pool, Throughput::new(1)));
/// # assert!(setup.get::<Dispatchers>().is_some_and(|dispatchers| dispatchers.has_dispatcher("reports")));
/// ```
///
/// # On Tokio
///
/// `spawn_system` takes this setup as well. The actors then run on the threads
/// of the fork-join executor, not on the workers of the Tokio runtime, so code
/// in an actor that needs the runtime has to hold its `Handle`.
pub fn std_threaded_setup() -> ActorSystemSetup {
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::default_dispatcher()),
    DEFAULT_THROUGHPUT,
  );
  ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers)
}
