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

//! The port that carries messages across a shard boundary.

use alloc::string::String;
use core::time::Duration;

use crate::kernel::message::Envelope;
use crate::kernel::sync::Arc;
use fraktor_actor_port::shutdown_hook::ShutdownHooks;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::ThreadSpawner;
use fraktor_actor_port::{DispatcherExecutorFactory, ProcessExit, WakeSignal};

/// The transport that carries the messages that have no mailbox to go to.
///
/// A message to an actor goes onto the actor's mailbox. A boundary carries
/// messages to a function reference, and those to a guardian or to the event
/// stream's unsubscriber on a system that its caller drives. When the default
/// dispatcher has an executor, the system hands the latter to that executor
/// instead. A message for a path or a selection that names no actor never
/// comes here: it is a dead letter at the send. Pekko has no direct equivalent: it always uses a mailbox and
/// a dispatcher. The port keeps the kernel free of threading and IO, and the
/// standard-library implementation lives in the adaptor.
pub trait ShardBoundary: Send + Sync {
  /// Reports elapsed monotonic time when the boundary supplies platform time.
  ///
  /// No system starts without a clock. A system on a boundary that returns
  /// `None` when the system is created needs a
  /// [`ClockSetup`](crate::kernel::actor::setup::ClockSetup) or a
  /// [`SchedulerSetup`](crate::kernel::actor::setup::SchedulerSetup). A boundary
  /// that has returned `Some` must keep returning `Some` for as long as a system
  /// uses it.
  ///
  /// When this returns `Some`, the value is a platform monotonic clock: it
  /// increases monotonically and advances with real time, never going back
  /// and never standing still while real time passes. Callers bound
  /// real-time waits by this clock, so a clock that only moves when a test
  /// moves it does not belong here: a boundary that cannot report platform
  /// time returns `None`, and a hand-driven clock is installed on the
  /// system instead.
  fn monotonic_time(&self) -> Option<Duration> {
    None
  }

  /// Returns the name of the user running the process, when the platform
  /// has one.
  ///
  /// Mirrors the `user.name` system property that Pekko reads when it
  /// renders its settings (`Helpers.scala:190-194`). A system on this
  /// boundary replaces the name with `<username>` in the text of its
  /// [`Settings`], so the text can go to a log. A boundary without a
  /// process user returns `None`, and the text is not redacted.
  ///
  /// [`Settings`]: crate::kernel::actor::actor_system::configuration::Settings
  fn user_name(&self) -> Option<String> {
    None
  }

  /// Returns the failure catcher a system on this boundary starts with,
  /// when the boundary supplies one.
  ///
  /// A boundary on the standard library returns the platform catcher (the
  /// adaptor's `UnwindCatcher`), so a system built on it catches an actor's
  /// panic as Pekko does. A boundary that returns `None` here yields a
  /// system that does not catch: its actors' panics unwind to the caller
  /// unless a catcher is installed on the system itself.
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    None
  }

  /// Returns what starts a thread of the platform, when the platform has
  /// threads.
  ///
  /// The system asks once, when it starts, and builds the factory of its
  /// threads on it, as Pekko's `ActorSystemImpl` does
  /// (`ActorSystem.scala:926-927`). A boundary without threads, as on a
  /// bare-metal target, returns `None`.
  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    None
  }

  /// Returns the factory for the default dispatcher's executor, when the
  /// platform has threads.
  ///
  /// Mirrors the `ExecutorService` behind Pekko's default dispatcher
  /// (`Dispatcher.scala:103-113`), used by `ActorSystem::execution_context`
  /// when no explicit dispatcher executor was registered in
  /// `ActorSystemSetup`. A boundary without threads, as on a bare-metal
  /// target, returns `None`, and tasks run inline.
  fn default_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    None
  }

  /// Returns whether [`default_dispatcher_executor_factory`] also runs the
  /// actors of the default dispatcher, when the setup registers no executor for it.
  ///
  /// The factory then stands for the `fallback` of Pekko's `default-executor`
  /// (`reference.conf:398-400`, `AbstractDispatcher.scala:441-446`), and the
  /// settings that the setup gives the dispatcher apply to it. A boundary whose
  /// system is driven by its caller returns `false`, which is the default.
  ///
  /// [`default_dispatcher_executor_factory`]: Self::default_dispatcher_executor_factory
  fn runs_default_dispatcher(&self) -> bool {
    false
  }

  /// Returns the factory for `pekko.actor.internal-dispatcher`
  /// (`reference.conf:643-653`), when the platform has threads.
  fn internal_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    None
  }

  /// Returns the factory for `pekko.actor.default-blocking-io-dispatcher`
  /// (`reference.conf:655-676`), when the platform has threads.
  fn blocking_io_dispatcher_executor_factory(&self) -> Option<Arc<dyn DispatcherExecutorFactory>> {
    None
  }

  /// Gives the platform a chance to exit the process after a fatal failure.
  ///
  /// With [`FatalErrorSettings`] on, the system invokes this hook when an
  /// actor's panic escapes the failure catcher of a delivery and unwinds
  /// to its driver. The driver still holds this system's execution permit
  /// when it calls the hook. The default implementation returns, which
  /// requests the system's termination as with the setting off. A build
  /// without `std` cannot catch the escaping panic at the driver.
  ///
  /// [`FatalErrorSettings`]: crate::kernel::actor::actor_system::configuration::FatalErrorSettings
  fn exit_on_fatal_error(&self) {}

  /// Returns the process shutdown hook registry, when the platform supplies one.
  ///
  /// Mirrors Pekko's `JVMShutdownHooks` (`CoordinatedShutdown.scala:371-383`).
  /// A boundary without process shutdown hooks returns `None`, in which case
  /// [`CoordinatedShutdown::add_cancellable_jvm_shutdown_hook`] returns an
  /// already-cancelled handle.
  ///
  /// [`CoordinatedShutdown::add_cancellable_jvm_shutdown_hook`]: crate::kernel::actor::actor_system::coordinated_shutdown::CoordinatedShutdown::add_cancellable_jvm_shutdown_hook
  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    None
  }

  /// Returns the process-exit port used by coordinated shutdown when
  /// `exit-jvm` (`exit_process`) is enabled, if the platform can exit a host
  /// process.
  ///
  /// Standard-library boundaries return `StdProcessExit`, which calls
  /// `std::process::exit`. Bare-metal or `no_std` boundaries inherit `None`.
  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    None
  }

  /// Names the execution context the caller runs on, so that a `no_std`
  /// system can tell a call back from the context that drives it, as an
  /// actor's `receive` makes, from a call by another context (#689).
  ///
  /// A system calls this on every call into it, from whichever context makes
  /// the call. A call reuses the system's execution permit only when the
  /// value equals the one recorded when the permit was taken, that is, when
  /// the same context holds the permit of the same system further out on its
  /// call stack. Any other call takes the permit or is refused at once with
  /// "already borrowed: re-entrant or concurrent use", as design decision D5
  /// fixes until stage 5 (#256).
  ///
  /// The value must follow this contract:
  ///
  /// - Two contexts that can be live at once never get the same value. They
  ///   are live at once when one can preempt the other or both can run in
  ///   parallel: an interrupt handler and the code it interrupted, two tasks
  ///   of an RTOS, two cores.
  /// - The value of a context stays the same for as long as the context can
  ///   hold the permit: it does not change in the middle of a handler, nor
  ///   while a task is preempted. A value may be reused after its context
  ///   has ended.
  /// - `usize::MAX` names no context: it is treated as `None`.
  ///
  /// On a single core without an RTOS, the active exception (0 in thread
  /// mode, the exception number in a handler) meets this contract, since an
  /// exception never preempts itself. With an RTOS, the value must also
  /// name the task; with more cores, the core. A boundary that cannot tell
  /// the contexts apart returns `None`, the default: a call back from
  /// `receive` is then refused as before. A constant declares that one
  /// context alone ever drives the system; when another context drives it
  /// anyway, the early refusal of D5 is lost.
  ///
  /// The call must be cheap and must not call back into the system. A
  /// boundary that wraps another and delegates to it forwards this method
  /// too; otherwise it names no context and the call back is refused.
  ///
  /// A `std` build never calls this: it tells threads apart by the permits
  /// each thread holds (#688), whatever the boundary names, so D5 holds
  /// there even for a boundary that returns a constant.
  fn reentry_context_id(&self) -> Option<usize> {
    None
  }

  /// Returns whether a caller may wait for the end of a system on this boundary when it
  /// drops the system.
  ///
  /// `false` forbids the wait on every thread, as for a platform with one context, where
  /// nothing else could bring the end about. `true`, the default, allows nothing by itself:
  /// the execution host also has to confirm that the calling thread may wait
  /// ([`ExecutionHost::caller_may_block`](fraktor_actor_port::ExecutionHost::caller_may_block)).
  fn may_block_caller(&self) -> bool {
    true
  }

  /// Posts one envelope for another shard to pick up.
  fn post(&self, envelope: Envelope);

  /// Takes one envelope if one is already waiting.
  ///
  /// The threads that drive a system take turns with it, and each waits until
  /// the call before its own has returned. So it must not wait for a thread
  /// that may drive the same system (#2628).
  fn poll(&self) -> Option<Envelope>;

  /// Waits at most `max` for one envelope.
  fn poll_within(&self, max: Duration) -> Option<Envelope>;

  /// Returns whether an envelope is already waiting on this boundary.
  ///
  /// The end of a system asks this in a turn of its own, as [`poll`](Self::poll)
  /// describes it. So this must not wait for such a thread either.
  fn has_pending(&self) -> bool;

  /// Returns the signal that wakes a caller waiting for work for the system
  /// of this boundary, when the boundary has one. The boundary raises it when
  /// an envelope is posted; the system raises it when a mailbox has work or
  /// a function reference has handled a message. Without one, a wait polls the boundary.
  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    None
  }

  /// Stops the boundary from taking new envelopes.
  ///
  /// After this call, `post` discards the envelope instead of handing it on,
  /// so a terminated shard cannot accumulate messages that would keep its
  /// handles, and through them the boundary, alive. Envelopes already waiting
  /// can still be taken by `poll`, so the shard can drain them before it goes
  /// away.
  fn close(&self);

  /// Returns whether this boundary has stopped taking messages for good, as
  /// a stopped function reference has, so that a handle posting here can
  /// report its recipient as terminated. A boundary that keeps no such
  /// state answers false.
  fn is_closed(&self) -> bool {
    false
  }
}
