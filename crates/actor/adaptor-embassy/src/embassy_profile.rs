// SPDX-License-Identifier: Apache-2.0

//! Bounded configuration presets for RAM-constrained Cortex-M Embassy targets.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxDefinition;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxKind;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxRequirement;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::MailboxSemantics;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::PushTimeout;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::dispatch::INTERNAL_DISPATCHER_ID;

const BOUNDED_MAILBOX_ID: &str = "pekko.actor.mailbox.bounded-queue-based";
const TYPED_DEFAULT_MAILBOX_ID: &str = "pekko.actor.typed.default-mailbox";

/// Bounded runtime defaults for Cortex-M Embassy targets (#2063).
///
/// Embedded microcontrollers such as RP2040 (264 KB SRAM, Cortex-M0+,
/// `thumbv6m-none-eabi`) and RP2350 (520 KB SRAM, Cortex-M33,
/// `thumbv8m.main-none-eabihf`) benefit from smaller
/// `LightArrayRevolverScheduler` timer wheels and bounded mailbox capacities
/// compared to server defaults.
///
/// Embedded runtime contract:
/// - **Bounded mailboxes**: configures `pekko.actor.default-mailbox` with
///   [`PushTimeout::Immediate`] so full mailboxes apply immediate overflow
///   semantics instead of blocking the single cooperative executor.
/// - **ISR-to-task handoff**: interrupt handlers must only call
///   `critical_section`-backed entry points such as
///   [`EmbassyBoundary::try_post`](crate::EmbassyBoundary::try_post),
///   [`EmbassyBoundary::post`](fraktor_actor_kernel::kernel::executor::ShardBoundary::post),
///   [`EmbassyWakeSignal::notify`](fraktor_actor_port::WakeSignal::notify), or
///   [`EmbassyWakeSignal::on_timer`](crate::EmbassyWakeSignal::on_timer),
///   and must never acquire a `spin::Mutex` inside an ISR.
/// - **Supervision under `panic = "abort"`**: panics abort on bare-metal
///   targets; actors report recoverable failures by returning
///   `Err(ActorError::...)` from `Actor::receive` or lifecycle hooks so parent
///   supervisors can apply `Resume`, `Restart`, `Stop`, or `Escalate`.
/// - **Linker script**: final Cortex-M binaries link with
///   `-Tlink.x -Tfraktor-ext.x` so `linkme_LIBRARY_EXTENSIONS` lands in FLASH
///   after `.rodata`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EmbassyProfile {
  mailbox_capacity: usize,
  tick_duration: Duration,
  ticks_per_wheel: u32,
  shutdown_timeout: Duration,
}

impl EmbassyProfile {
  /// Conservative defaults sized for RP2040 (`thumbv6m-none-eabi`, 264 KB SRAM).
  #[must_use]
  pub const fn rp2040() -> Self {
    Self {
      mailbox_capacity: 16,
      tick_duration: Duration::from_millis(10),
      ticks_per_wheel: 64,
      shutdown_timeout: Duration::from_secs(2),
    }
  }

  /// Balanced defaults sized for RP2350 (`thumbv8m.main-none-eabihf`, 520 KB SRAM).
  #[must_use]
  pub const fn rp2350() -> Self {
    Self {
      mailbox_capacity: 32,
      tick_duration: Duration::from_millis(10),
      ticks_per_wheel: 128,
      shutdown_timeout: Duration::from_secs(3),
    }
  }

  /// Returns the recommended bounded mailbox capacity for actors under this profile.
  #[must_use]
  pub const fn mailbox_capacity(&self) -> usize {
    self.mailbox_capacity
  }

  /// Returns the scheduler tick duration.
  #[must_use]
  pub const fn tick_duration(&self) -> Duration {
    self.tick_duration
  }

  /// Returns the scheduler wheel bucket count (always a power of two).
  #[must_use]
  pub const fn ticks_per_wheel(&self) -> u32 {
    self.ticks_per_wheel
  }

  /// Returns the scheduler shutdown timeout.
  #[must_use]
  pub const fn shutdown_timeout(&self) -> Duration {
    self.shutdown_timeout
  }

  /// Builds [`SchedulerSettings`] matching this profile's bounded wheel parameters.
  #[must_use]
  pub fn scheduler_settings(&self) -> SchedulerSettings {
    SchedulerSettings::new(self.tick_duration)
      .with_ticks_per_wheel(self.ticks_per_wheel)
      .with_shutdown_timeout(self.shutdown_timeout)
  }

  /// Builds [`DispatchSettings`] that bounds user and typed actor mailboxes
  /// and stashes to [`mailbox_capacity`](Self::mailbox_capacity) with
  /// immediate push-timeout semantics (avoiding blocking pushes on a single
  /// executor), while leaving `pekko.actor.default-mailbox` unbounded for the
  /// system's built-in guardians (`ActorRefProvider.scala:322-324`, `:543-552`).
  #[must_use]
  pub fn dispatch_settings(&self) -> DispatchSettings {
    let mut settings = DispatchSettings::new();
    let bounded = MailboxDefinition::bounded(self.mailbox_capacity, self.mailbox_capacity)
      .with_push_timeout(PushTimeout::Immediate);
    settings.set_dispatcher_mailbox_requirement(
      DEFAULT_DISPATCHER_ID,
      MailboxRequirement::Semantics(MailboxSemantics::Bounded),
    );
    settings.set_dispatcher_mailbox_requirement(
      INTERNAL_DISPATCHER_ID,
      MailboxRequirement::Semantics(MailboxSemantics::Unbounded),
    );
    settings.define_mailbox(BOUNDED_MAILBOX_ID, bounded);
    settings.define_mailbox(TYPED_DEFAULT_MAILBOX_ID, bounded);
    settings.set_mailbox_kind(TYPED_DEFAULT_MAILBOX_ID, MailboxKind::Bounded);
    settings
  }

  /// Builds an [`ActorSystemSetup`] applying
  /// [`scheduler_settings`](Self::scheduler_settings),
  /// [`dispatch_settings`](Self::dispatch_settings), and running default
  /// loggers on `pekko.actor.internal-dispatcher` so they keep unbounded
  /// mailboxes.
  #[must_use]
  pub fn actor_system_setup(&self) -> ActorSystemSetup {
    ActorSystemSetup::empty()
      .with_setup(self.scheduler_settings())
      .with_setup(self.dispatch_settings())
      .with_setup(LoggersSetup::defaults().with_loggers_dispatcher(INTERNAL_DISPATCHER_ID))
  }
}

impl Default for EmbassyProfile {
  fn default() -> Self {
    Self::rp2040()
  }
}
