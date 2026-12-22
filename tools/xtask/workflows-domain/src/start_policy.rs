// SPDX-License-Identifier: Apache-2.0
//! Unified start decision for scheduled heavy CI runs and Heavy Dispatch (#2189).
//!
//! Both `xtask schedule-gate` (in `ci.yml`, `lean-verify.yml`, `quint-verify.yml`) and
//! `xtask heavy-due` (in `heavy-dispatch.yml`) call `heavy_start_decision` so PR priority and the
//! 175-minute before/after interval floor cannot diverge across entry points.

use crate::heavy::interval_elapsed;

/// Number of in-progress PR CI runs at or above which non-exception heavy runs defer (#2173).
pub const PR_IN_PROGRESS_DEFER_THRESHOLD: u32 = 3;

/// Result of reading the live PR / Merge Queue CI backlog from GitHub Actions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueRead {
  /// Queue counts were read cleanly.
  Ok { queued_pr: u32, queued_mq: u32, in_progress_pr: u32 },
  /// GitHub API read failed or returned unreadable data (fails closed to defer).
  Unreadable,
}

/// State of the most recent actually-started heavy run on `main` (excluding deferred/gate-only
/// runs and the caller's own run).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LastStart {
  /// No qualifying heavy run exists in the scanned history.
  Never,
  /// The most recent qualifying heavy run started `minutes` ago and has completed.
  Minutes(u64),
  /// A qualifying heavy run is still queued or in progress.
  Running,
  /// Run history could not be read reliably (fails closed to defer).
  Unreadable,
}

/// Time remaining until the next scheduled exception run for this workflow.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NextException {
  /// This workflow has no scheduled exception run (e.g. `lean-verify.yml`).
  None,
  /// The next scheduled exception run is `minutes` from now.
  Minutes(u64),
}

/// Named exception categories that bypass PR-priority and interval deferral (#2189).
/// Future #2188 max-age exemptions extend this enum with a dedicated variant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeferException {
  /// Regular non-exception heavy run.
  None,
  /// Daily `ci.yml` platform run (`17 3 * * *`).
  CiDailyPlatform,
  /// Weekly `quint-verify.yml` Full run (`37 18 * * 6`).
  QuintWeeklyFull,
}

/// Outcome of the upstream schedule-gate job (or pre-check step).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GateStatus {
  /// Gate job completed successfully.
  Succeeded,
  /// Gate job failed, was cancelled, or did not produce a result.
  FailedOrMissing,
}

/// Specific reason a non-exception heavy run was deferred.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeferReason {
  /// Upstream gate job failed or was missing.
  GateFailed,
  /// PR/MQ queue state could not be read from GitHub.
  QueueUnreadable,
  /// At least one PR heavy workflow run is queued.
  PrQueued,
  /// At least one merge-group heavy workflow run is queued.
  MqQueued,
  /// At least `PR_IN_PROGRESS_DEFER_THRESHOLD` PR CI runs are in progress.
  PrInProgressBusy,
  /// A qualifying heavy run for this workflow is already running.
  LastStartRunning,
  /// Previous run history could not be read reliably.
  LastStartUnreadable,
  /// Fewer than `HEAVY_INTERVAL_MINUTES` (175) minutes have elapsed since the last heavy start.
  TooSoonSinceLastStart,
  /// Fewer than `HEAVY_INTERVAL_MINUTES` (175) minutes remain until the next exception run.
  TooCloseToNextException,
}

/// Verdict of `heavy_start_decision`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StartDecision {
  /// Start the heavy workflow jobs.
  Start,
  /// Defer starting the heavy workflow jobs for the named reason.
  Defer(DeferReason),
}

/// Single authoritative start decision for scheduled heavy workflows and Heavy Dispatch (#2189).
///
/// - Named exceptions (`CiDailyPlatform`, `QuintWeeklyFull`) always return `Start`.
/// - Non-exception runs return `Start` if and only if:
///   1. `gate == GateStatus::Succeeded`,
///   2. `queue == QueueRead::Ok { queued_pr: 0, queued_mq: 0, in_progress_pr }` with
///      `in_progress_pr < 3`,
///   3. `last` is `Never` or `Minutes(m)` with `m >= 175`, and
///   4. `next_ex` is `None` or `Minutes(m)` with `m >= 175`.
pub fn heavy_start_decision(
  ex: DeferException,
  gate: GateStatus,
  queue: QueueRead,
  last: LastStart,
  next_ex: NextException,
) -> StartDecision {
  match ex {
    | DeferException::CiDailyPlatform | DeferException::QuintWeeklyFull => return StartDecision::Start,
    | DeferException::None => {},
  }
  match gate {
    | GateStatus::FailedOrMissing => return StartDecision::Defer(DeferReason::GateFailed),
    | GateStatus::Succeeded => {},
  }
  match queue {
    | QueueRead::Unreadable => return StartDecision::Defer(DeferReason::QueueUnreadable),
    | QueueRead::Ok { queued_pr, queued_mq, in_progress_pr } => {
      if queued_pr > 0 {
        return StartDecision::Defer(DeferReason::PrQueued);
      }
      if queued_mq > 0 {
        return StartDecision::Defer(DeferReason::MqQueued);
      }
      if in_progress_pr >= PR_IN_PROGRESS_DEFER_THRESHOLD {
        return StartDecision::Defer(DeferReason::PrInProgressBusy);
      }
    },
  }
  match last {
    | LastStart::Running => return StartDecision::Defer(DeferReason::LastStartRunning),
    | LastStart::Unreadable => return StartDecision::Defer(DeferReason::LastStartUnreadable),
    | LastStart::Minutes(elapsed) => {
      if !interval_elapsed(elapsed) {
        return StartDecision::Defer(DeferReason::TooSoonSinceLastStart);
      }
    },
    | LastStart::Never => {},
  }
  match next_ex {
    | NextException::Minutes(remaining) => {
      if !interval_elapsed(remaining) {
        return StartDecision::Defer(DeferReason::TooCloseToNextException);
      }
    },
    | NextException::None => {},
  }
  StartDecision::Start
}
