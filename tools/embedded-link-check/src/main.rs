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

use alloc::sync::Arc;
use core::alloc::{GlobalAlloc, Layout};
use core::cell::UnsafeCell;
use core::panic::PanicInfo;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;

use cortex_m as _;
use cortex_m_rt::entry;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::message::Envelope;

/// An extension this binary registers at link time.
use core::ptr;
use fraktor_actor_kernel::library_extension;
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

/// The boundary of a single-shard system on a board.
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
}

#[entry]
fn main() -> ! {
  let system = ActorSystem::new("embedded", Arc::new(LocalBoundary));
  assert!(system.has_extension(&RegisteredHereId));
  loop {}
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
  loop {}
}

const ARENA: usize = 64 * 1024;

/// Hands out a fixed arena once, as far as it goes.
struct Bump {
  arena: UnsafeCell<[u8; ARENA]>,
  next: AtomicUsize,
}

// SAFETY: `next` hands each byte of the arena out at most once.
unsafe impl Sync for Bump {}

unsafe impl GlobalAlloc for Bump {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let base = self.arena.get() as usize;
    let mut next = self.next.load(Ordering::Relaxed);
    loop {
      let start = (base + next + layout.align() - 1) & !(layout.align() - 1);
      let end = start - base + layout.size();
      if end > ARENA {
        return ptr::null_mut();
      }
      match self.next.compare_exchange_weak(next, end, Ordering::Relaxed, Ordering::Relaxed) {
        | Ok(_) => return start as *mut u8,
        | Err(seen) => next = seen,
      }
    }
  }

  unsafe fn dealloc(&self, _ptr: *mut u8, _layout: Layout) {}
}

#[global_allocator]
static ALLOCATOR: Bump = Bump { arena: UnsafeCell::new([0; ARENA]), next: AtomicUsize::new(0) };
