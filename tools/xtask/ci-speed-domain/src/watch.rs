// SPDX-License-Identifier: Apache-2.0
//! Turns verdicts into at most one open notice.

mod action;
mod event;
mod generation;
mod metric;
mod notice;
mod notice_id;
mod open_notice;
mod reported;
mod run_count;
mod streak;
#[cfg(test)]
#[path = "watch_test.rs"]
mod tests;
mod track;
mod watch_state;

pub use action::Action;
pub use event::Event;
pub use generation::Generation;
pub use metric::Metric;
pub use notice::Notice;
pub use notice_id::NoticeId;
pub use open_notice::OpenNotice;
pub use reported::Reported;
pub use run_count::RunCount;
pub use streak::Streak;
pub use track::Track;
pub use watch_state::WatchState;

/// Advances the watch by one event and says what to do about the notice.
pub const fn step(state: WatchState, event: Event) -> (WatchState, Action) {
  match event {
    | Event::Looked { metric, total, verdict } => state.look(metric, total, verdict),
    | Event::Acked(sent) => (state.acknowledge(sent), Action::Nothing),
    | Event::Closed(id) => (state.close(id), Action::Nothing),
    | Event::Rebaselined => (state.rebaseline(), Action::Nothing),
  }
}
