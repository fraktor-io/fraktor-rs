// SPDX-License-Identifier: Apache-2.0

use std::{
  alloc::{GlobalAlloc, Layout, System},
  sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
  thread::sleep,
  time::{Duration, Instant},
};

/// The system allocator, counting what passes through it while counting is on.
pub(super) struct CountingAllocator;

static COUNTING: AtomicBool = AtomicBool::new(true);
static ALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static DEALLOC_COUNT: AtomicU64 = AtomicU64::new(0);
static DEALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicU64 = AtomicU64::new(0);
static PEAK_BYTES: AtomicU64 = AtomicU64::new(0);

/// The totals since the start of the process.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HeapCounters {
  pub alloc_count:   u64,
  pub alloc_bytes:   u64,
  pub dealloc_count: u64,
  pub dealloc_bytes: u64,
  pub live_bytes:    u64,
  pub peak_bytes:    u64,
}

impl HeapCounters {
  pub fn read() -> Self {
    Self {
      alloc_count:   ALLOC_COUNT.load(Relaxed),
      alloc_bytes:   ALLOC_BYTES.load(Relaxed),
      dealloc_count: DEALLOC_COUNT.load(Relaxed),
      dealloc_bytes: DEALLOC_BYTES.load(Relaxed),
      live_bytes:    LIVE_BYTES.load(Relaxed),
      peak_bytes:    PEAK_BYTES.load(Relaxed),
    }
  }

  /// Reads the counters once no thread has used the heap for 50 ms. Workers
  /// release messages, actors, and their own thread state after they reply.
  pub fn read_at_rest() -> Self {
    const POLL: Duration = Duration::from_millis(10);
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last = Self::read();
    let mut quiet = 0;
    while quiet < 5 {
      assert!(Instant::now() < deadline, "the heap is still in use 10 s after the last message");
      sleep(POLL);
      let current = Self::read();
      quiet = if current == last { quiet + 1 } else { 0 };
      last = current;
    }
    last
  }

  /// The allocations that have not been freed.
  pub fn live_allocs(&self) -> u64 {
    self.alloc_count - self.dealloc_count
  }
}

/// Turns the counters off for the rest of the process. Threads that share the
/// counters' cache lines would otherwise add to the CPU time being measured.
pub(super) fn stop_counting() {
  COUNTING.store(false, Relaxed);
}

fn grow_live(bytes: u64) {
  let live = LIVE_BYTES.fetch_add(bytes, Relaxed) + bytes;
  PEAK_BYTES.fetch_max(live, Relaxed);
}

fn count_alloc(pointer: *mut u8, size: usize) {
  if !pointer.is_null() && COUNTING.load(Relaxed) {
    ALLOC_COUNT.fetch_add(1, Relaxed);
    ALLOC_BYTES.fetch_add(size as u64, Relaxed);
    grow_live(size as u64);
  }
}

// SAFETY: every method passes its arguments unchanged to `System` and returns
// what `System` returned. The counters are atomics, which do not allocate.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let pointer = System.alloc(layout);
    count_alloc(pointer, layout.size());
    pointer
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    let pointer = System.alloc_zeroed(layout);
    count_alloc(pointer, layout.size());
    pointer
  }

  unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
    if COUNTING.load(Relaxed) {
      DEALLOC_COUNT.fetch_add(1, Relaxed);
      DEALLOC_BYTES.fetch_add(layout.size() as u64, Relaxed);
      LIVE_BYTES.fetch_sub(layout.size() as u64, Relaxed);
    }
    System.dealloc(pointer, layout);
  }

  /// Counts as one allocation of the new size and one release of the old size.
  unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    let moved = System.realloc(pointer, layout, new_size);
    if !moved.is_null() && COUNTING.load(Relaxed) {
      let (old, new) = (layout.size() as u64, new_size as u64);
      ALLOC_COUNT.fetch_add(1, Relaxed);
      ALLOC_BYTES.fetch_add(new, Relaxed);
      DEALLOC_COUNT.fetch_add(1, Relaxed);
      DEALLOC_BYTES.fetch_add(old, Relaxed);
      if new >= old {
        grow_live(new - old);
      } else {
        LIVE_BYTES.fetch_sub(old - new, Relaxed);
      }
    }
    moved
  }
}
