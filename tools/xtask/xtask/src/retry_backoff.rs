// SPDX-License-Identifier: Apache-2.0
//! `xtask retry-backoff`: evaluates bounded exponential backoff schedules via `retry-backoff-domain`.

use retry_backoff_domain::{plan_wait, BackoffPolicy};

const USAGE: &str = "usage: xtask retry-backoff plan --initial-ms N --max-ms N --multiplier N --max-attempts N --attempt N [--max-total-ms N] [--waited-ms N] [--remaining-ms N]";

fn parse_u64(flag: &str, value: Option<&String>) -> Result<u64, String> {
  let raw = value.ok_or_else(|| format!("missing value for {flag}"))?;
  raw.parse::<u64>().map_err(|_| format!("invalid u64 for {flag}: {raw}"))
}

fn parse_u32(flag: &str, value: Option<&String>) -> Result<u32, String> {
  let raw = value.ok_or_else(|| format!("missing value for {flag}"))?;
  raw.parse::<u32>().map_err(|_| format!("invalid u32 for {flag}: {raw}"))
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let [cmd, rest @ ..] = args else {
    return Err(USAGE.into());
  };
  if cmd != "plan" {
    return Err(USAGE.into());
  }

  let mut initial_ms: Option<u64> = None;
  let mut max_ms: Option<u64> = None;
  let mut multiplier: Option<u32> = None;
  let mut max_attempts: Option<u32> = None;
  let mut attempt: Option<u32> = None;
  let mut max_total_ms: Option<u64> = None;
  let mut waited_ms: u64 = 0;
  let mut remaining_ms: Option<u64> = None;

  let mut idx = 0;
  while idx < rest.len() {
    let flag = rest[idx].as_str();
    let val = rest.get(idx + 1);
    match flag {
      | "--initial-ms" => initial_ms = Some(parse_u64(flag, val)?),
      | "--max-ms" => max_ms = Some(parse_u64(flag, val)?),
      | "--multiplier" => multiplier = Some(parse_u32(flag, val)?),
      | "--max-attempts" => max_attempts = Some(parse_u32(flag, val)?),
      | "--attempt" => attempt = Some(parse_u32(flag, val)?),
      | "--max-total-ms" => max_total_ms = Some(parse_u64(flag, val)?),
      | "--waited-ms" => waited_ms = parse_u64(flag, val)?,
      | "--remaining-ms" => remaining_ms = Some(parse_u64(flag, val)?),
      | other => return Err(format!("unknown option: {other}")),
    }
    idx += 2;
  }

  let policy = BackoffPolicy::new(
    initial_ms.ok_or("missing --initial-ms")?,
    max_ms.ok_or("missing --max-ms")?,
    multiplier.ok_or("missing --multiplier")?,
    max_attempts.ok_or("missing --max-attempts")?,
    max_total_ms,
  );
  let attempt = attempt.ok_or("missing --attempt")?;
  match plan_wait(policy, attempt, waited_ms, remaining_ms) {
    | Some(delay_ms) => println!("wait={delay_ms}"),
    | None => println!("stop"),
  }
  Ok(())
}
