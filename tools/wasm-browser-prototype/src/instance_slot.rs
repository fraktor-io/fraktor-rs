// SPDX-License-Identifier: Apache-2.0
//! The one actor system a Wasm instance runs at a time, by generation.
//!
//! The host names a generation in every call. A system can be stopped and a
//! new one created in the same instance, and the host may still deliver a
//! pump or a timer it scheduled for the old one. Such a callback must never
//! reach the new system: the slot rejects every call whose generation is not
//! the active one.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::system_driver::DriverAttachError;

use crate::{HostWakeSignal, WasmPump};

/// Where the slot is in its life cycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
  Empty,
  Running(u32),
  Stopping(u32),
}

/// The answer to a call that names a generation.
#[derive(Debug, PartialEq, Eq)]
pub enum Entry<T> {
  /// The call named the active generation and took effect.
  Accepted(T),
  /// The call named another generation and changed nothing.
  Stale,
}

/// What a pump of the active generation did.
#[derive(Debug, PartialEq, Eq)]
pub enum Pumped<P> {
  /// The system still runs; the host pumps again when asked.
  Pending,
  /// The system terminated. The slot is empty again and hands back the
  /// generation's payload.
  Terminated(P),
}

/// Why `create` refused a generation.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
  /// A generation is still running or stopping.
  Occupied,
  /// Generations only grow, so an old callback can never name a new system.
  NotNewer,
  /// Attaching a [`WasmPump`] to the generation's system failed.
  Attach(DriverAttachError),
}

struct Generation<P> {
  id:       u32,
  stopping: bool,
  // Declared before `system` so the pump detaches cleanly when a generation drops.
  pump:     WasmPump,
  system:   ActorSystem,
  payload:  P,
}

/// Holds at most one driven system and the host-side data `P` it keeps.
pub struct InstanceSlot<P> {
  active: Option<Generation<P>>,
  newest: u32,
  stale:  u64,
}

impl<P> InstanceSlot<P> {
  pub const fn new() -> Self {
    Self { active: None, newest: 0, stale: 0 }
  }

  pub fn phase(&self) -> Phase {
    match &self.active {
      | None => Phase::Empty,
      | Some(generation) if generation.stopping => Phase::Stopping(generation.id),
      | Some(generation) => Phase::Running(generation.id),
    }
  }

  /// The number of calls rejected for naming another generation.
  pub fn stale_rejections(&self) -> u64 {
    self.stale
  }

  /// Starts driving `system` (created with `WasmRuntimeSetup`) as generation
  /// `id`, which must be newer than every generation before it.
  pub fn create(&mut self, id: u32, system: ActorSystem, payload: P) -> Result<(), Refused> {
    if self.active.is_some() {
      return Err(Refused::Occupied);
    }
    if id <= self.newest {
      return Err(Refused::NotNewer);
    }
    let pump = WasmPump::attach(&system).map_err(Refused::Attach)?;
    self.newest = id;
    self.active = Some(Generation { id, stopping: false, pump, system, payload });
    Ok(())
  }

  /// Returns the wake signal of generation `id` while it is active.
  pub fn wake_signal(&self, id: u32) -> Option<Arc<HostWakeSignal>> {
    self.active.as_ref().filter(|generation| generation.id == id).map(|g| Arc::clone(g.pump.wake_signal()))
  }

  /// The payload of generation `id` while it is active, for the host to read
  /// progress. A read is not a callback, so a miss is not counted as stale.
  pub fn payload(&self, id: u32) -> Option<&P> {
    self.active.as_ref().filter(|generation| generation.id == id).map(|generation| &generation.payload)
  }

  /// Runs `f` on the payload of generation `id`.
  pub fn with<R>(&mut self, id: u32, f: impl FnOnce(&mut P) -> R) -> Entry<R> {
    self.accept(id).map_or(Entry::Stale, |generation| Entry::Accepted(f(&mut generation.payload)))
  }

  /// Asks generation `id` to terminate. Repeating the request changes nothing.
  pub fn request_stop(&mut self, id: u32) -> Entry<()> {
    let Some(generation) = self.accept(id) else { return Entry::Stale };
    generation.stopping = true;
    drop(generation.system.terminate());
    Entry::Accepted(())
  }

  /// The host's pump for generation `id`.
  pub fn pump(&mut self, id: u32) -> Entry<Pumped<P>> {
    if self.accept(id).is_none() {
      return Entry::Stale;
    }
    let Some(mut generation) = self.active.take() else { return Entry::Stale };
    if generation.pump.pump().is_pending() {
      self.active = Some(generation);
      return Entry::Accepted(Pumped::Pending);
    }
    Entry::Accepted(Pumped::Terminated(generation.payload))
  }

  /// The host's timer callback for `token` of generation `id`. Returns
  /// whether a pending wait of that generation still owned the timer.
  pub fn on_timer(&mut self, id: u32, token: u32) -> Entry<bool> {
    let Some(generation) = self.accept(id) else { return Entry::Stale };
    Entry::Accepted(generation.pump.on_timer(token))
  }

  fn accept(&mut self, id: u32) -> Option<&mut Generation<P>> {
    match &mut self.active {
      | Some(generation) if generation.id == id => Some(generation),
      | _ => {
        self.stale += 1;
        None
      },
    }
  }
}

impl<P> Default for InstanceSlot<P> {
  fn default() -> Self {
    Self::new()
  }
}
