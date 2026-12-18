// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Decisions of the FSM timer scan coverage check (#1163).
//!
//! Each measured test cancels a state timer once with no unrelated timers and,
//! for each group of unrelated timers, once with 1,000 and once with 2,000 of
//! them. Every run is paired with a setup-only run, and the difference of the
//! two coverage readings is what the cancellation executed. A cancellation that
//! does not scan unrelated timers reads the expected rows and executes the same
//! counters with 1,000 and with 2,000 unrelated timers.

/// A measured method, identified by the type its `impl` block is for and its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
  CancelFsmStateTimer,
  RemoveFsmTimer,
}

impl Method {
  pub const ALL: [Method; 2] = [Method::CancelFsmStateTimer, Method::RemoveFsmTimer];

  #[must_use]
  pub fn name(self) -> &'static str {
    match self {
      | Method::CancelFsmStateTimer => "cancel_fsm_state_timer",
      | Method::RemoveFsmTimer => "remove_fsm_timer",
    }
  }

  /// The type whose `impl` block defines the method. `ActorContext` has a
  /// `cancel_fsm_state_timer` of its own that only delegates.
  #[must_use]
  pub fn owner(self) -> &'static str {
    match self {
      | Method::CancelFsmStateTimer => "SharedTables",
      | Method::RemoveFsmTimer => "ExecutorState",
    }
  }
}

/// A test of `executor_value::tests` the check measures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MeasuredTest {
  AbsentStateTimer,
  OrdinaryStateSlot,
  LatestExtraStateTimer,
}

impl MeasuredTest {
  pub const ALL: [MeasuredTest; 3] =
    [MeasuredTest::AbsentStateTimer, MeasuredTest::OrdinaryStateSlot, MeasuredTest::LatestExtraStateTimer];

  #[must_use]
  pub fn name(self) -> &'static str {
    match self {
      | MeasuredTest::AbsentStateTimer => "cancelling_an_absent_state_timer_needs_no_scan",
      | MeasuredTest::OrdinaryStateSlot => "cancelling_the_ordinary_state_slot_needs_no_scan",
      | MeasuredTest::LatestExtraStateTimer => {
        "cancelling_the_latest_extra_state_timer_only_considers_local_state_reservations"
      },
    }
  }
}

/// Rows of the timer table `method` may read in `test`. Removing a timer reads
/// none, and finding the latest extra state timer reads the actor's own three
/// state reservations.
#[must_use]
pub fn expected_rows(test: MeasuredTest, method: Method) -> u64 {
  match method {
    | Method::RemoveFsmTimer => 0,
    | Method::CancelFsmStateTimer => match test {
      | MeasuredTest::AbsentStateTimer => 0,
      | MeasuredTest::OrdinaryStateSlot => 0,
      | MeasuredTest::LatestExtraStateTimer => 3,
    },
  }
}

/// Executions a cancellation added to one counter over its setup-only run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Extra {
  count: u64,
}

impl Extra {
  #[must_use]
  pub fn count(self) -> u64 {
    self.count
  }
}

/// The executions the cancelling run added to the setup-only run, or `None`
/// when the cancelling run counted fewer.
#[must_use]
pub fn extra(setup: u64, cancelled: u64) -> Option<Extra> {
  match cancelled.checked_sub(setup) {
    | Some(count) => Some(Extra { count }),
    | None => None,
  }
}

/// A place in a method that reads rows of the timer table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Site {
  /// `fsm_timers.get`, which reads one row per execution.
  Lookup { executions: Extra },
  /// `fsm_timers.iter` or `fsm_timers.range`, which reads one row per
  /// execution of the first callback body after it, if one follows.
  Iteration { line: u32, entries: Extra, body: Option<Extra> },
}

/// Rows a method read, or the first iterator that ran without a callback body
/// to count its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Rows {
  Counted { rows: u64 },
  Unmeasured { line: u32 },
}

/// Adds the rows read at `site`. Counts saturate, so an overflow can only
/// differ from the expectation.
#[must_use]
pub fn scan(acc: Rows, site: Site) -> Rows {
  match acc {
    | Rows::Unmeasured { .. } => acc,
    | Rows::Counted { rows } => match site {
      | Site::Lookup { executions } => Rows::Counted { rows: rows.saturating_add(executions.count) },
      | Site::Iteration { line, entries, body } => match body {
        | Some(read) => Rows::Counted { rows: rows.saturating_add(read.count) },
        | None => {
          if entries.count == 0 {
            acc
          } else {
            Rows::Unmeasured { line }
          }
        },
      },
    },
  }
}

/// Why a sample fails, naming the method.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Finding {
  /// The method ran `times` times instead of once.
  Entered { method: Method, times: u64 },
  /// An iterator of the method ran without a callback body counting its rows.
  Unmeasured { method: Method, line: u32 },
  /// The method read `rows` rows where it should read `expected`.
  Scanned { method: Method, rows: u64, expected: u64 },
  /// A counter of the method changed from `low` to `high` as the unrelated
  /// timers grew from 1,000 to 2,000.
  Grew { method: Method, line: u32, low: u64, high: u64 },
}

/// A cancellation runs the method exactly once.
#[must_use]
pub fn entered(method: Method, entries: Extra) -> Option<Finding> {
  if entries.count == 1 {
    None
  } else {
    Some(Finding::Entered { method, times: entries.count })
  }
}

/// A cancellation reads exactly the rows `expected_rows` allows.
#[must_use]
pub fn scanned(test: MeasuredTest, method: Method, read: Rows) -> Option<Finding> {
  match read {
    | Rows::Unmeasured { line } => Some(Finding::Unmeasured { method, line }),
    | Rows::Counted { rows } => {
      let expected = expected_rows(test, method);
      if rows == expected {
        None
      } else {
        Some(Finding::Scanned { method, rows, expected })
      }
    },
  }
}

/// The counter of a method that changed most between the run with 1,000 and
/// the run with 2,000 unrelated timers, the first one on a tie.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Growth {
  Steady,
  Grew { line: u32, low: Extra, high: Extra },
}

fn gap(low: Extra, high: Extra) -> u64 {
  if high.count > low.count {
    high.count.wrapping_sub(low.count)
  } else {
    low.count.wrapping_sub(high.count)
  }
}

/// Adds the readings of one counter on `line`, in source order.
#[must_use]
pub fn compare(acc: Growth, line: u32, low: Extra, high: Extra) -> Growth {
  if low.count == high.count {
    return acc;
  }
  match acc {
    | Growth::Steady => Growth::Grew { line, low, high },
    | Growth::Grew { low: widest_low, high: widest_high, .. } => {
      if gap(low, high) > gap(widest_low, widest_high) {
        Growth::Grew { line, low, high }
      } else {
        acc
      }
    },
  }
}

/// A changed counter fails the sample pair of `method`.
#[must_use]
pub fn grown(method: Method, growth: Growth) -> Option<Finding> {
  match growth {
    | Growth::Steady => None,
    | Growth::Grew { line, low, high } => Some(Finding::Grew { method, line, low: low.count, high: high.count }),
  }
}
