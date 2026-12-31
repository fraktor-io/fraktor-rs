// SPDX-License-Identifier: Apache-2.0

//! The frames that the runs of one cell count, while another context looks
//! (#2378).
//!
//! The count and the hand-over of the cell are the kernel's own. A run writes
//! the count with plain stores, which loses nothing only because one run at a
//! time has the cell. loom sees both files ([`WATCHED`]).

use alloc::boxed::Box;
use core::cell::Cell;
use core::mem;
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_port::{ExecutionHost, PanicPayload, WakeSignal};
use loom::cell::UnsafeCell;
use loom::thread;

use crate::kernel::dispatch::mailbox::{AcquireCell, CellSlot};
use crate::kernel::executor::cell::{CellActivity, CellFrame};
use crate::kernel::sync::Arc;

/// The files whose atomics loom sees when runs hand the cell over.
pub const WATCHED: &[&str] = &["cell/activity.rs", "mailbox/cell_slot.rs"];

/// The file whose atomics loom sees when one run has the cell all the time.
pub const WATCHED_COUNT: &[&str] = &["cell/activity.rs"];

loom::thread_local! {
  static CONTEXT: Cell<Option<usize>> = Cell::new(None);
}

/// The host of the models, which names each thread as the model does.
pub struct NamingHost;

impl ExecutionHost for NamingHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    CONTEXT.with(Cell::get)
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    None
  }
}

/// What the runs of the models count their frames in, and what the first of
/// them did before its first frame.
struct Record {
  activity: CellActivity,
  begun: UnsafeCell<bool>,
}

// SAFETY: `begun` is written once, before the first frame, and loom checks that
// every read comes after that.
unsafe impl Send for Record {}
// SAFETY: as above.
unsafe impl Sync for Record {}

impl Record {
  fn new() -> Arc<Self> {
    let record = Arc::new(Self { activity: CellActivity::new(), begun: UnsafeCell::new(false) });
    // loom wants to see every atomic of the record before the threads do.
    drop(CellFrame::enter(&record.activity, None));
    record
  }

  fn begin(&self) {
    // SAFETY: only the first run writes, and nobody reads before its frame.
    self.begun.with_mut(|begun| unsafe { *begun = true });
  }

  /// Handles a message whose actor runs a hook meanwhile, as `context`. In
  /// each frame, and between the two ends, the context finds itself inside.
  fn run(&self, context: usize) {
    let inside = |place: &str| {
      assert!(self.activity.runs_frame(), "{context} finds no frame {place}");
      assert!(self.activity.runs_on(Some(context)), "{context} does not find itself {place}");
    };
    let message = CellFrame::enter(&self.activity, Some(context));
    inside("in the message");
    let hook = CellFrame::enter(&self.activity, Some(context));
    inside("in the hook");
    drop(hook);
    inside("after the hook");
    drop(message);
  }

  /// Looks from `context`, which runs no frame at the moment.
  fn look(&self, context: usize) {
    assert!(!self.activity.runs_on(Some(context)), "{context} finds itself in a frame of another context");
    if self.activity.runs_frame() {
      // SAFETY: loom reports this read when the frame does not order it after
      // the write.
      assert!(self.begun.with(|begun| unsafe { *begun }), "a frame comes after the begin");
    }
  }
}

/// Starts a thread that the host names `context`.
fn start(context: usize, work: impl FnOnce() + 'static) -> thread::JoinHandle<()> {
  thread::spawn(move || {
    CONTEXT.with(|name| name.set(Some(context)));
    work();
  })
}

/// Two contexts run the cell, one after the other as the slot lets them have
/// it, and both look afterwards. No frame is lost and none is left over.
pub fn runs_hand_the_cell_over() {
  let record = Record::new();
  let slot = Arc::new(CellSlot::new(Some(Box::new(false))));
  assert!(slot.has_cell(), "loom wants to see the slot before the threads do as well");
  let runs = [1, 2].map(|context| {
    let (record, slot) = (Arc::clone(&record), Arc::clone(&slot));
    start(context, move || {
      // A run that finds the cell in another run ends at once.
      if let AcquireCell::Acquired(mut has_begun) = slot.acquire() {
        if !*has_begun {
          record.begin();
          *has_begun = true;
        }
        record.run(context);
        assert!(slot.release(has_begun).is_none(), "the slot is open");
      }
      record.look(context);
    })
  });
  runs.into_iter().for_each(|run| run.join().expect("a run"));
  assert!(!record.activity.runs_frame(), "a frame is left over");
  assert!(slot.close().is_some_and(|has_begun| *has_begun), "one of them got the cell and gave it back");
  // The slot is empty. Its drop would ask loom's atomic for a `&mut`, which
  // loom does not give.
  mem::forget(slot);
}

/// One context runs the cell while another one looks. Whoever finds a frame
/// finds what the run did before it.
pub fn a_context_looks_at_a_run() {
  let record = Record::new();
  let run = {
    let record = Arc::clone(&record);
    start(1, move || {
      record.begin();
      record.run(1);
    })
  };
  let looks = {
    let record = Arc::clone(&record);
    start(2, move || record.look(2))
  };
  looks.join().expect("the context that looks");
  run.join().expect("the run");
  assert!(!record.activity.runs_frame(), "a frame is left over");
}

/// Two contexts count frames at once, which the kernel never lets them do. This
/// shows that a model finds the update that gets lost then.
pub fn two_contexts_count_at_once() {
  let record = Record::new();
  let runs = [1, 2].map(|context| {
    let record = Arc::clone(&record);
    start(context, move || drop(CellFrame::enter(&record.activity, Some(context))))
  });
  runs.into_iter().for_each(|run| run.join().expect("a run"));
  assert!(!record.activity.runs_frame(), "a frame is left over");
}
