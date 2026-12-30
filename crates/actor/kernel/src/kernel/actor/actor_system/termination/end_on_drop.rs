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

//! How the drop of its owner or a detaching driver ends a system.

use alloc::format;
use core::time::Duration;

use fraktor_actor_domain::actor_system::{CallerContext, SystemDropDecision, SystemDropInput, SystemRunner};
use fraktor_actor_domain::executor::PoolDrainDecision;
use fraktor_actor_port::execution_host;

use super::end_wait::EndWait;
use super::shutdown_job::ShutdownJob;
use crate::kernel::actor::actor_system::configuration::{system_log_source, SYSTEM_LOG_CLASS};
use crate::kernel::actor::actor_system::coordinated_shutdown::settings::CoordinatedShutdownSettings;
use crate::kernel::actor::actor_system::extensions::ExtensionRegistry;
use crate::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use crate::kernel::actor::logging::Warning;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::executor::Executor;
use crate::kernel::sync::Arc;

impl ActorSystem {
  /// Ends the system for its owner, which drops it now.
  ///
  /// Pekko ends a system with `close`, which calls `terminate` and waits
  /// (`ActorSystem.scala:1137-1141`). This waits only where
  /// [`SystemDropDecision`] allows it. Elsewhere the system goes on without the
  /// caller: on an attached `SystemDriver`, on the threads of its dispatchers,
  /// or on a thread that the platform starts for it.
  pub(in super::super) fn end_on_drop(&self, extensions: &Arc<dyn ExtensionRegistry>) {
    let executor = &self.executor;
    let caller = CallerContext::from_host(execution_host().caller_may_block());
    let inside_own_work = executor.is_dropped_inside_own_work();
    let extensions = match Executor::try_hand_over_to_driver(executor, Arc::clone(extensions)) {
      | Ok(()) => {
        debug_assert!(matches!(
          SystemDropDecision::decide(SystemDropInput {
            runner: SystemRunner::classify(true, executor.is_fully_pooled(), executor.uses_async_pool_for_drop()),
            caller_may_block: caller.may_block(executor.boundary_permits_blocking()),
            inside_own_work,
          }),
          SystemDropDecision::HandOver
        ));
        self.begin_end_without_owner();
        executor.wake_driver();
        return;
      },
      | Err(extensions) => extensions,
    };
    let decision = SystemDropDecision::decide(SystemDropInput {
      runner: SystemRunner::classify(false, executor.is_fully_pooled(), executor.uses_async_pool_for_drop()),
      caller_may_block: caller.may_block(executor.boundary_permits_blocking()),
      inside_own_work,
    });
    let limit = close_limit(&self.setup);
    match decision {
      | SystemDropDecision::WaitForPool => {
        self.begin_end_without_owner();
        if EndWait::new(executor, &self.setup).wait_for_pooled_drop(limit) {
          EndWait::settle(executor, true);
        } else {
          self.warn_of_the_limit(limit);
          Executor::keep_alive_until_terminated(executor, extensions);
        }
      },
      | SystemDropDecision::HandOver => {
        // The threads may finish the end before this call returns, so the
        // reference that they clear is there first.
        Executor::keep_alive_until_terminated(executor, extensions);
        self.begin_end_without_owner();
      },
      | SystemDropDecision::DriveHere { waits: true } => {
        self.begin_end_without_owner();
        let over = EndWait::new(executor, &self.setup).run_bounded(limit);
        EndWait::settle(executor, over);
      },
      | SystemDropDecision::DriveHere { waits: false } => {
        if caller.may_run_ready_work(inside_own_work) {
          self.begin_end_without_owner();
          if EndWait::new(executor, &self.setup).run_ready(limit) == PoolDrainDecision::Idle {
            EndWait::settle(executor, executor.end_is_over());
            return;
          }
        }
        Executor::keep_alive_until_terminated(executor, extensions);
        ShutdownJob::start(self.downgrade(), limit, executor.platform());
      },
    }
  }

  /// Starts the end of the system, and lets a system whose end cannot complete
  /// close once its actors have stopped.
  fn begin_end_without_owner(&self) {
    self.executor.abandon();
    drop(self.terminate());
  }

  fn warn_of_the_limit(&self, limit: Duration) {
    let message = format!(
      "ActorSystem [{}] did not terminate within [{limit:?}] during drop; continuing termination on background threads",
      self.name
    );
    self.event_stream().publish(Warning::new(system_log_source(&self.name), SYSTEM_LOG_CLASS, &message));
  }
}

/// Finishes termination for a system whose owner dropped it while a driver was
/// attached, and whose driver is now detaching after taking the stored
/// self-keep-alive reference under `Executor::inner` (design §5.3).
pub(crate) fn finish_handed_over_termination(
  executor: &Arc<Executor>,
  extensions: Arc<dyn ExtensionRegistry>,
  weak: &WeakActorSystem,
) {
  if executor.end_is_over() && executor.reservations().live() == 0 {
    EndWait::settle(executor, true);
    drop(extensions);
    return;
  }
  let caller = CallerContext::from_host(execution_host().caller_may_block());
  let inside_own_work = executor.is_dropped_inside_own_work();
  let decision = SystemDropDecision::decide(SystemDropInput {
    runner: SystemRunner::classify(false, executor.is_fully_pooled(), executor.uses_async_pool_for_drop()),
    caller_may_block: caller.may_block(executor.boundary_permits_blocking()),
    inside_own_work,
  });
  let limit = close_limit(extensions.setup());
  match decision {
    | SystemDropDecision::WaitForPool => {
      executor.abandon();
      drop(weak.terminate());
      if EndWait::new(executor, extensions.setup()).wait_for_pooled_drop(limit) {
        EndWait::settle(executor, true);
      } else {
        Executor::keep_alive_until_terminated(executor, extensions);
      }
    },
    | SystemDropDecision::HandOver => {
      Executor::keep_alive_until_terminated(executor, extensions);
      executor.abandon();
      drop(weak.terminate());
    },
    | SystemDropDecision::DriveHere { waits: true } => {
      executor.abandon();
      drop(weak.terminate());
      let over = EndWait::new(executor, extensions.setup()).run_bounded(limit);
      EndWait::settle(executor, over);
    },
    | SystemDropDecision::DriveHere { waits: false } => {
      if caller.may_run_ready_work(inside_own_work) {
        executor.abandon();
        drop(weak.terminate());
        if EndWait::new(executor, extensions.setup()).run_ready(limit) == PoolDrainDecision::Idle {
          EndWait::settle(executor, executor.end_is_over());
          return;
        }
      }
      Executor::keep_alive_until_terminated(executor, extensions);
      ShutdownJob::start(weak.clone(), limit, executor.platform());
    },
  }
}

/// How long `close` waits (`close-actor-system-timeout`, `reference.conf:1309`).
fn close_limit(setup: &ActorSystemSetup) -> Duration {
  setup.get::<CoordinatedShutdownSettings>().map_or_else(
    || CoordinatedShutdownSettings::defaults().close_actor_system_timeout(),
    CoordinatedShutdownSettings::close_actor_system_timeout,
  )
}
