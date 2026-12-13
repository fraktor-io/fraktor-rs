// SPDX-License-Identifier: Apache-2.0

//! A binary for thumbv7em-none-eabihf, built against the bundle without
//! std. `_start` is the root the linker keeps everything from, so the
//! kernel's reference to the host symbol survives `--gc-sections` and must
//! be resolved.

#![no_std]
#![no_main]

// The bundle defines the execution host the binary links, and nothing else
// here names it.
extern crate fraktor_actor as _;

use core::alloc::{GlobalAlloc, Layout};
use core::cell::UnsafeCell;
use core::panic::PanicInfo;
use core::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel::{ActorSystem, ShardBoundary};

/// Names the one execution context of the board.
use core::ptr;
struct OneContext;

impl ShardBoundary for OneContext {
  fn reentry_context_id(&self) -> Option<usize> {
    Some(0)
  }
}

#[no_mangle]
pub extern "C" fn _start() -> ! {
  let system = ActorSystem::new(OneContext);
  let _ = system.with_permit(|system| {
    let _ = system.with_permit(|_| {});
  });
  loop {}
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
  loop {}
}

const ARENA: usize = 4096;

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
