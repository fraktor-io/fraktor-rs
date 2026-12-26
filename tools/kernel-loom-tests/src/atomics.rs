// SPDX-License-Identifier: Apache-2.0

//! What the kernel's source finds under the name `portable_atomic` in this
//! crate, so that a model can put the kernel's own atomics under loom (#95).
//!
//! loom switches threads, and lets a load return an older value, only at its
//! own atomics. Outside a model that watches, each type here is
//! `portable_atomic`'s. While a [`Watching`] lives, an atomic made in one of
//! its files is loom's, and so is every fence. The rest stay plain, as the
//! record of a lock's holder does, which means something only to the holder:
//! loom would try every order of those accesses too, and learn nothing.
//!
//! loom takes a `SeqCst` access for an `AcqRel` one. So it lets a thread that
//! writes one word and then reads another miss what a second thread, which
//! does the same the other way round, has written, although the one order of
//! all `SeqCst` accesses forbids that both miss it. The types here give this
//! back. The newest value is found by
//!
//! - a `SeqCst` read, when that value was written with `SeqCst` or before a
//!   `SeqCst` fence of the thread that wrote it, and by
//! - a weaker read after a `SeqCst` fence of its thread, when that value was
//!   written with `SeqCst` before the fence.
//!
//! loom itself orders two fences. No other access gains anything, so loom still
//! finds the failure when an access is weaker than the source needs.
//!
//! The one order here is the order in which loom runs the accesses. A `Relaxed`
//! read can show a thread a write that is later than a `SeqCst` one, and leave
//! the thread free to miss the earlier write even with `SeqCst`. loom does not
//! find a failure that needs this. In the other direction, loom reports a
//! failure that cannot happen where a weaker write hides a `SeqCst` one from
//! the read that has to find it.
//!
//! A model can leave one kind of order out of the kernel's source
//! ([`LeftOut`]), to show that loom then finds the failure.

use core::cell::{Cell, RefCell};
use core::convert::identity;
use core::panic::Location;
use core::ptr;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::thread_local;
use std::vec::Vec;

pub use plain_portable_atomic::{AtomicI32, AtomicI64, AtomicIsize, AtomicU64, Ordering};

/// The files where an exchange may also fail on an older value.
///
/// An exchange that fails is a load, so it may return one. loom's exchange
/// reads only the newest value, which hides a wake that gets lost because of
/// a missing order. A file is here only when its models need this: it makes
/// the models of the unlocked send four times as slow.
///
/// The exchanges of such a file fail with `Relaxed`. With `Acquire`, the look
/// before an exchange that then succeeds could order more than the exchange
/// alone does, and hide a race.
const FAILS_ON_OLDER_VALUES: &[&str] = &["sync/lend_cell.rs"];

/// The order that a model leaves out of what it watches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeftOut {
  /// None: the kernel's source as it is.
  Nothing,
  /// `Acquire`, at every load and every change.
  Acquire,
  /// `Release`, at every store and every change.
  Release,
  /// Every fence.
  Fences,
  /// The one order of all `SeqCst` accesses, which are then like `Acquire`
  /// and `Release` ones.
  TotalOrder,
}

impl LeftOut {
  /// The order in which loom makes an access that the source makes with
  /// `order`. `strongest` is the strongest order of such an access without a
  /// place in the one order of all `SeqCst` accesses.
  fn weaken(self, order: Ordering, strongest: Ordering) -> Ordering {
    match (self, order) {
      | (Self::Acquire, Ordering::Acquire) | (Self::Release, Ordering::Release) => Ordering::Relaxed,
      | (Self::Acquire, Ordering::AcqRel) => Ordering::Release,
      | (Self::Release, Ordering::AcqRel) => Ordering::Acquire,
      | (Self::TotalOrder, Ordering::SeqCst) => strongest,
      | _ => order,
    }
  }

  /// Returns whether an access with `order` has a place in the one order of
  /// all `SeqCst` accesses.
  fn is_in_total_order(self, order: Ordering) -> bool {
    order == Ordering::SeqCst && self != Self::TotalOrder
  }

  /// Called after a thread has written with `order`.
  fn after_write(self, order: Ordering, newest: &Arc<Newest>) {
    let number = newest.number.fetch_add(1, Ordering::Relaxed) + 1;
    newest.fenced.store(false, Ordering::Relaxed);
    if self.is_in_total_order(order) {
      newest.place.store(next_place(), Ordering::Relaxed);
    } else {
      newest.place.store(NO_PLACE, Ordering::Relaxed);
      UNFENCED.with(|writes| writes.borrow_mut().push((Arc::clone(newest), number)));
    }
  }

  /// Returns whether the one order lets a read with `order` find the newest
  /// value.
  fn finds(self, newest: &Newest, order: Ordering) -> bool {
    let place = newest.place.load(Ordering::Relaxed);
    if self.is_in_total_order(order) {
      place != NO_PLACE || newest.fenced.load(Ordering::Relaxed)
    } else {
      place != NO_PLACE && place < LAST_FENCE.with(Cell::get)
    }
  }
}

/// The newest write of one atomic in one run of a model.
#[derive(Default)]
struct Newest {
  /// Its number among the writes of that atomic.
  number: plain_portable_atomic::AtomicUsize,
  /// Its place in the one order of all `SeqCst` accesses and fences, or
  /// [`NO_PLACE`].
  place: plain_portable_atomic::AtomicUsize,
  /// Whether a `SeqCst` fence of its thread follows it. A write with a place
  /// needs no such fence.
  fenced: plain_portable_atomic::AtomicBool,
}

/// Stands for the place of a write that has none.
const NO_PLACE: usize = 0;

/// Returns the next place in the one order of all `SeqCst` accesses and
/// fences: loom runs one thread at a time.
fn next_place() -> usize {
  LAST_PLACE.set(LAST_PLACE.get() + 1);
  LAST_PLACE.get()
}

thread_local! {
  // Every thread of a model reads this one, as it does `WATCH`.
  static LAST_PLACE: Cell<usize> = const { Cell::new(NO_PLACE) };
}

loom::thread_local! {
  /// The place of the last `SeqCst` fence of the thread.
  static LAST_FENCE: Cell<usize> = Cell::new(NO_PLACE);
  /// The writes of the thread without a place that no `SeqCst` fence of the
  /// thread follows yet, by their numbers.
  static UNFENCED: RefCell<Vec<(Arc<Newest>, usize)>> = RefCell::new(Vec::new());
}

#[derive(Clone, Copy)]
struct Watch {
  files: &'static [&'static str],
  left_out: LeftOut,
}

thread_local! {
  // loom runs every thread of a model on the thread that called it, so all
  // of them read this one.
  static WATCH: Cell<Option<Watch>> = const { Cell::new(None) };
}

// A thread that unwinds out of a model drops what it holds, and loom may
// have ended its run by then.
fn watch() -> Option<Watch> {
  if thread::panicking() {
    None
  } else {
    WATCH.get()
  }
}

/// Puts the atomics of some files under loom until it is dropped, for the
/// models that the thread that made it runs. None of those files may hold an
/// atomic in a `static`: loom's atomics end with the run they were made in.
#[must_use]
pub struct Watching(());

impl Watching {
  /// Watches the atomics made in `files`, named by the ends of their paths,
  /// and every fence, without what `left_out` names.
  pub fn new(files: &'static [&'static str], left_out: LeftOut) -> Self {
    WATCH.set(Some(Watch { files, left_out }));
    Self(())
  }
}

impl Drop for Watching {
  fn drop(&mut self) {
    WATCH.set(None);
  }
}

/// `portable_atomic::fence`, or loom's while a model watches.
pub fn fence(order: Ordering) {
  match watch() {
    | None => plain_portable_atomic::fence(order),
    | Some(watch) if watch.left_out == LeftOut::Fences => {},
    | Some(_) => {
      loom::sync::atomic::fence(order);
      if order == Ordering::SeqCst {
        LAST_FENCE.with(|last| last.set(next_place()));
        for (newest, number) in UNFENCED.with(RefCell::take) {
          if newest.number.load(Ordering::Relaxed) == number {
            newest.fenced.store(true, Ordering::Relaxed);
          }
        }
      }
    },
  }
}

// loom's own atomic holds what `$into` makes of a value, and never holds
// `$never`.
macro_rules! atomic_that_loom_can_see {
  (
    $name:ident $(<$target:ident>)?, $value:ty, $seen:ty, $into:path, $from:path, $never:expr, $($change:ident),+
  ) => {
    #[doc = concat!("`portable_atomic::", stringify!($name), "`, or loom's while a model watches the file it is made in.")]
    pub struct $name $(<$target>)? {
      /// The value while nobody watches, and the first value of `seen`.
      plain: plain_portable_atomic::$name $(<$target>)?,
      made_in: &'static str,
      seen: OnceLock<($seen, Arc<Newest>)>,
    }

    impl $(<$target>)? $name $(<$target>)? {
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::new`.")]
      #[track_caller]
      pub const fn new(value: $value) -> Self {
        let made_in = Location::caller().file();
        Self { plain: plain_portable_atomic::$name::new(value), made_in, seen: OnceLock::new() }
      }

      // loom reports a causality violation when the thread that comes here
      // first is not ordered before the others: a model touches what it
      // watches before it starts its threads.
      fn seen(&self) -> Option<(&$seen, &Arc<Newest>, LeftOut)> {
        let watch = watch()?;
        if !watch.files.iter().any(|file| self.made_in.ends_with(file)) {
          return None;
        }
        let (seen, newest) = self
          .seen
          .get_or_init(|| (<$seen>::new($into(self.plain.load(Ordering::Relaxed))), Arc::default()));
        Some((seen, newest, watch.left_out))
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::get_mut`.")]
      ///
      /// # Panics
      ///
      /// Panics once a model has seen the value: loom's own atomics give no
      /// reference to theirs.
      pub fn get_mut(&mut self) -> &mut $value {
        assert!(self.seen.get().is_none(), "a model has seen this value already");
        self.plain.get_mut()
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::load`.")]
      pub fn load(&self, order: Ordering) -> $value {
        match self.seen() {
          | None => self.plain.load(order),
          | Some((seen, newest, left_out)) => {
            let loaded = if left_out.finds(newest, order) {
              // Only an exchange reads the newest value for sure. This one
              // fails, so it changes nothing.
              let order = left_out.weaken(order, Ordering::Acquire);
              seen.compare_exchange($never, $never, order, order).expect_err("a value that no word of the kernel has")
            } else {
              seen.load(left_out.weaken(order, Ordering::Acquire))
            };
            $from(loaded)
          },
        }
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::store`.")]
      pub fn store(&self, value: $value, order: Ordering) {
        match self.seen() {
          | None => self.plain.store(value, order),
          | Some((seen, newest, left_out)) => {
            seen.store($into(value), left_out.weaken(order, Ordering::Release));
            left_out.after_write(order, newest);
          },
        }
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::fetch_update`.")]
      pub fn fetch_update(
        &self,
        success: Ordering,
        failure: Ordering,
        mut update: impl FnMut($value) -> Option<$value>,
      ) -> Result<$value, $value> {
        match self.seen() {
          | None => self.plain.fetch_update(success, failure, update),
          | Some((seen, newest, left_out)) => {
            let changed = seen.fetch_update(
              left_out.weaken(success, Ordering::AcqRel),
              left_out.weaken(failure, Ordering::Acquire),
              |value| update($from(value)).map($into),
            );
            if changed.is_ok() {
              left_out.after_write(success, newest);
            }
            changed.map($from).map_err($from)
          },
        }
      }

      atomic_that_loom_can_see!(@exchange $name, $value, $into, $from: compare_exchange, compare_exchange_weak);
      atomic_that_loom_can_see!(@change $name, $value, $into, $from: $($change),+);
    }
  };
  (@exchange $name:ident, $value:ty, $into:path, $from:path: $($exchange:ident),+) => {
    $(
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::", stringify!($exchange), "`.")]
      pub fn $exchange(
        &self,
        current: $value,
        new: $value,
        success: Ordering,
        failure: Ordering,
      ) -> Result<$value, $value> {
        match self.seen() {
          | None => self.plain.$exchange(current, new, success, failure),
          | Some((seen, newest, left_out)) => {
            if FAILS_ON_OLDER_VALUES.iter().any(|file| self.made_in.ends_with(file)) {
              let found = self.load(failure);
              if found != current {
                return Err(found);
              }
            }
            let changed = seen.$exchange(
              $into(current),
              $into(new),
              left_out.weaken(success, Ordering::AcqRel),
              left_out.weaken(failure, Ordering::Acquire),
            );
            if changed.is_ok() {
              left_out.after_write(success, newest);
            }
            changed.map($from).map_err($from)
          },
        }
      }
    )+
  };
  (@change $name:ident, $value:ty, $into:path, $from:path: $($change:ident),+) => {
    $(
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::", stringify!($change), "`.")]
      pub fn $change(&self, value: $value, order: Ordering) -> $value {
        match self.seen() {
          | None => self.plain.$change(value, order),
          | Some((seen, newest, left_out)) => {
            let before = seen.$change($into(value), left_out.weaken(order, Ordering::AcqRel));
            left_out.after_write(order, newest);
            $from(before)
          },
        }
      }
    )+
  };
}

fn is_true(value: u8) -> bool {
  value != 0
}

atomic_that_loom_can_see!(
  AtomicBool,
  bool,
  loom::sync::atomic::AtomicU8,
  u8::from,
  is_true,
  u8::MAX,
  swap,
  fetch_or,
  fetch_and
);
atomic_that_loom_can_see!(
  AtomicU8,
  u8,
  loom::sync::atomic::AtomicU8,
  identity,
  identity,
  u8::MAX,
  swap,
  fetch_add,
  fetch_sub,
  fetch_or,
  fetch_and
);
atomic_that_loom_can_see!(
  AtomicU32,
  u32,
  loom::sync::atomic::AtomicU32,
  identity,
  identity,
  u32::MAX,
  swap,
  fetch_add,
  fetch_sub,
  fetch_or,
  fetch_and
);
atomic_that_loom_can_see!(
  AtomicUsize,
  usize,
  loom::sync::atomic::AtomicUsize,
  identity,
  identity,
  usize::MAX,
  swap,
  fetch_add,
  fetch_sub,
  fetch_or,
  fetch_and
);
atomic_that_loom_can_see!(
  AtomicPtr<T>,
  *mut T,
  loom::sync::atomic::AtomicPtr<T>,
  identity,
  identity,
  ptr::without_provenance_mut(usize::MAX),
  swap
);

impl Default for AtomicU8 {
  #[track_caller]
  fn default() -> Self {
    Self::new(0)
  }
}
