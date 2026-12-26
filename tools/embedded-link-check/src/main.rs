// SPDX-License-Identifier: Apache-2.0

//! A Cortex-M binary that starts a system of fraktor-actor without std and
//! registers one extension with `library_extension!`. check.py links it
//! with cortex-m-rt's `link.x`, with and without `-Tfraktor-ext.x`, and
//! reads where the registrations land. It never runs.

#![no_std]
#![no_main]

extern crate alloc;
// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use alloc::boxed::Box;
use core::alloc::{GlobalAlloc, Layout};
use core::cell::{Cell, UnsafeCell};
use core::panic::PanicInfo;
use core::ptr;
use core::time::Duration;

use cortex_m as _;
use cortex_m_rt::entry;
use critical_section::Mutex;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_kernel::kernel::sync::Arc;
use fraktor_actor_kernel::library_extension;

/// An extension this binary registers at link time.
struct RegisteredHere;

impl Extension for RegisteredHere {}

/// The id of [`RegisteredHere`].
struct RegisteredHereId;

impl ExtensionId for RegisteredHereId {
  type Ext = RegisteredHere;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<RegisteredHere, ExtensionError> {
    Ok(RegisteredHere)
  }
}

library_extension!(RegisteredHereId);

/// The boundary of a single-shard system on a board. Its clock stands still,
/// because this binary is only linked: a real board reads a timer here.
struct LocalBoundary;

impl ShardBoundary for LocalBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}

  fn monotonic_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }
}

#[entry]
fn main() -> ! {
  let boundary: Arc<dyn ShardBoundary> = Arc::from(Box::new(LocalBoundary) as Box<dyn ShardBoundary>);
  let system = ActorSystem::new("embedded", boundary);
  assert!(system.has_extension(&RegisteredHereId));
  loop {}
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
  loop {}
}

const ARENA: usize = 64 * 1024;

/// Hands out a fixed arena once, as far as it goes.
/// Synchronizes via `critical_section` so the binary links on ARMv6-M targets
/// without native pointer-width CAS (`thumbv6m-none-eabi`) as well as ARMv7E-M
/// and ARMv8-M (`thumbv7em-none-eabihf`, `thumbv8m.main-none-eabihf`).
struct Bump {
  arena: UnsafeCell<[u8; ARENA]>,
  next: Mutex<Cell<usize>>,
}

// SAFETY: `next` hands each byte of the arena out at most once inside a critical section.
unsafe impl Sync for Bump {}

unsafe impl GlobalAlloc for Bump {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let base = self.arena.get() as usize;
    critical_section::with(|cs| {
      let next = self.next.borrow(cs).get();
      let start = (base + next + layout.align() - 1) & !(layout.align() - 1);
      let end = start - base + layout.size();
      if end > ARENA {
        return ptr::null_mut();
      }
      self.next.borrow(cs).set(end);
      start as *mut u8
    })
  }

  unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
}

#[global_allocator]
static ALLOCATOR: Bump = Bump { arena: UnsafeCell::new([0; ARENA]), next: Mutex::new(Cell::new(0)) };
