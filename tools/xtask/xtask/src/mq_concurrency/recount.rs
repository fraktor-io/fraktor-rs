// SPDX-License-Identifier: Apache-2.0
//! Counts the online runners again while they are too few (#2494).
use std::{
  io::{self, Read},
  process::{Command, Output, Stdio},
  thread,
  time::{Duration, Instant},
};

use mq_concurrency_domain::{RunnerCount, RECOUNT_INTERVAL_SECS, RECOUNT_LIMIT_SECS};
use serde_json::Value;

use super::{
  count_online_runners, fetch_all_runners_with, gh_get_command, parse_gh_get, read_json_file, runners_endpoint,
  CliOptions, GhApiError,
};

/// Clock and runner list that a cycle uses to count the runners again.
pub(super) trait RecountSource {
  fn wait(&mut self, secs: u32);
  /// Whole seconds since the first count ended, on a clock that never goes back.
  fn elapsed_secs(&mut self) -> u32;
  /// Counts the online runners, or fails when that takes longer than `limit_secs`.
  fn count_online(&mut self, limit_secs: u32) -> Result<u32, String>;
}

pub(super) struct LiveRecounts<'a> {
  pub(super) opts: &'a CliOptions,
  pub(super) first_count_ended: Instant,
}

impl RecountSource for LiveRecounts<'_> {
  fn wait(&mut self, secs: u32) {
    thread::sleep(Duration::from_secs(u64::from(secs)));
  }

  fn elapsed_secs(&mut self) -> u32 {
    u32::try_from(self.first_count_ended.elapsed().as_secs()).unwrap_or(u32::MAX)
  }

  fn count_online(&mut self, limit_secs: u32) -> Result<u32, String> {
    let started = Instant::now();
    let limit = Duration::from_secs(u64::from(limit_secs));
    let runners = fetch_all_runners_with(|page| {
      let endpoint = runners_endpoint(&self.opts.repo, page);
      let output = output_within(gh_get_command(&endpoint), limit.saturating_sub(started.elapsed()))
        .map_err(|e| GhApiError::Other(format!("gh api GET {endpoint}: {e}")))?;
      parse_gh_get(&endpoint, &output)
    })
    .map_err(GhApiError::into_message)?;
    count_online_runners(&runners, &self.opts.runner_label)
  }
}

/// Recounts read from `--recounts-file`, the offline counterpart of `--runners-file`: a JSON array
/// of `{ "elapsed_secs": <u32>, "ended_secs": <u32>, "runners": <runners payload> }`. The recording
/// is the clock: a count starts at `elapsed_secs` and its answer is complete at `ended_secs`, which
/// is optional and defaults to `elapsed_secs`.
pub(super) struct RecordedRecounts<'a> {
  label: &'a str,
  recounts: Vec<Value>,
  taken: usize,
  now: u32,
}

impl<'a> RecordedRecounts<'a> {
  pub(super) fn load(opts: &'a CliOptions) -> Result<Self, String> {
    let recounts = match &opts.recounts_file {
      | Some(path) => read_json_file(path)?
        .as_array()
        .cloned()
        .ok_or_else(|| format!("{}: recounts must be a JSON array", path.display()))?,
      | None => Vec::new(),
    };
    for (idx, recount) in recounts.iter().enumerate() {
      let started = u32_field(recount, "elapsed_secs").ok_or(format!("recounts[{idx}] missing u32 elapsed_secs"))?;
      if !recount["ended_secs"].is_null() && u32_field(recount, "ended_secs").is_none_or(|ended| ended < started) {
        return Err(format!("recounts[{idx}] ended_secs must be a u32 that is not before elapsed_secs"));
      }
    }
    Ok(Self { label: &opts.runner_label, recounts, taken: 0, now: 0 })
  }

  fn latest(&self) -> Option<&Value> {
    self.recounts.get(self.taken.checked_sub(1)?)
  }
}

impl RecountSource for RecordedRecounts<'_> {
  fn wait(&mut self, _secs: u32) {
    self.taken += 1;
    self.now = self.latest().and_then(|recount| u32_field(recount, "elapsed_secs")).unwrap_or(self.now);
  }

  fn elapsed_secs(&mut self) -> u32 {
    self.now
  }

  fn count_online(&mut self, _limit_secs: u32) -> Result<u32, String> {
    let recount = self.latest().ok_or("the recording has no further count")?;
    let ended = u32_field(recount, "ended_secs");
    let online = count_online_runners(&recount["runners"], self.label);
    self.now = ended.unwrap_or(self.now);
    online
  }
}

fn u32_field(recount: &Value, name: &str) -> Option<u32> {
  recount[name].as_u64().and_then(|secs| u32::try_from(secs).ok())
}

/// Waits, then counts the runners once more. Fails when that cannot end within `RECOUNT_LIMIT_SECS`
/// of the first count, and does not start a wait that would reach the limit.
pub(super) fn count_again(count: RunnerCount, source: &mut dyn RecountSource) -> Result<RunnerCount, String> {
  let over_limit = || format!("no decision within {RECOUNT_LIMIT_SECS} seconds");
  if source.elapsed_secs().saturating_add(RECOUNT_INTERVAL_SECS) >= RECOUNT_LIMIT_SECS {
    return Err(over_limit());
  }
  source.wait(RECOUNT_INTERVAL_SECS);
  let started_at = source.elapsed_secs();
  let remaining = RECOUNT_LIMIT_SECS.checked_sub(started_at).filter(|secs| *secs > 0).ok_or_else(over_limit)?;
  let online = source.count_online(remaining)?;
  if source.elapsed_secs() > RECOUNT_LIMIT_SECS {
    return Err(over_limit());
  }
  Ok(count.recounted(online, started_at))
}

/// Runs `command` and kills it when it has not ended within `limit`.
///
/// The limit covers `command` itself and not processes that it starts: one that outlives `command`
/// and keeps its output open delays the return past `limit`. `gh api` starts none.
pub(super) fn output_within(mut command: Command, limit: Duration) -> Result<Output, String> {
  let started = Instant::now();
  let mut child = command
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .map_err(|e| format!("failed to launch: {e}"))?;
  // Both pipes are drained on threads, so a long answer cannot fill one and stall the child.
  let stdout = drain(child.stdout.take());
  let stderr = drain(child.stderr.take());
  loop {
    if let Some(status) = child.try_wait().map_err(|e| format!("wait failed: {e}"))? {
      let join = |reader: thread::JoinHandle<io::Result<Vec<u8>>>| {
        reader.join().map_err(|_| "output reader panicked".to_owned())?.map_err(|e| format!("read failed: {e}"))
      };
      return Ok(Output { status, stdout: join(stdout)?, stderr: join(stderr)? });
    }
    if started.elapsed() >= limit {
      child.kill().map_err(|e| format!("kill failed: {e}"))?;
      child.wait().map_err(|e| format!("wait failed: {e}"))?;
      return Err(format!("no answer within {} seconds", limit.as_secs()));
    }
    thread::sleep(Duration::from_millis(50));
  }
}

fn drain<R: Read + Send + 'static>(pipe: Option<R>) -> thread::JoinHandle<io::Result<Vec<u8>>> {
  thread::spawn(move || {
    let mut bytes = Vec::new();
    if let Some(mut pipe) = pipe {
      pipe.read_to_end(&mut bytes)?;
    }
    Ok(bytes)
  })
}
