#![allow(dead_code)]

use std::io::{self, BufRead};
use std::process::ExitCode;
use std::time::Duration;

#[path = "../../../../crates/fraktor-actor-kernel/src/kernel/actor/scheduler/round_up.rs"]
mod round_up;

const NANOS_PER_SEC: u128 = 1_000_000_000;

fn duration(nanos: u128) -> Duration {
  Duration::new((nanos / NANOS_PER_SEC) as u64, (nanos % NANOS_PER_SEC) as u32)
}

fn main() -> ExitCode {
  let mut checked = 0_usize;
  let mut mismatches = 0_usize;
  for line in io::stdin().lock().lines() {
    let line = line.expect("read a case");
    let fields: Vec<u128> = line.split_whitespace().map(|field| field.parse().expect("a number")).collect();
    let [delay, tick, expected] = fields[..] else { panic!("three numbers per line: {line}") };
    let actual = round_up::round_up(duration(delay), duration(tick)).as_nanos();
    checked += 1;
    if actual != expected {
      mismatches += 1;
      eprintln!("delay={delay} tick={tick} model={expected} rust={actual}");
    }
  }
  println!("checked={checked} mismatches={mismatches}");
  if checked == 0 || mismatches != 0 { ExitCode::FAILURE } else { ExitCode::SUCCESS }
}
