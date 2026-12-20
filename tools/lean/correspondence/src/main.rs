#![allow(dead_code)]

use std::io::{self, BufRead, Write};
use std::process::ExitCode;
use std::time::Duration;

#[path = "../../../../crates/fraktor-actor-kernel/src/kernel/actor/scheduler/round_up.rs"]
mod round_up;

const NANOS_PER_SEC: u128 = 1_000_000_000;

fn duration(nanos: u128) -> Duration {
  Duration::new((nanos / NANOS_PER_SEC) as u64, (nanos % NANOS_PER_SEC) as u32)
}

fn check_cases<R: BufRead, W: Write>(reader: R, err: &mut W) -> (usize, usize) {
  let mut checked = 0_usize;
  let mut mismatches = 0_usize;
  for line in reader.lines() {
    let line = line.expect("read a case");
    let fields: Vec<u128> = line.split_whitespace().map(|field| field.parse().expect("a number")).collect();
    let [delay, tick, expected] = fields[..] else { panic!("three numbers per line: {line}") };
    let actual = round_up::round_up(duration(delay), duration(tick)).as_nanos();
    checked += 1;
    if actual != expected {
      mismatches += 1;
      writeln!(err, "delay={delay} tick={tick} model={expected} rust={actual}").expect("write mismatch");
    }
  }
  (checked, mismatches)
}

fn exit_code(checked: usize, mismatches: usize) -> ExitCode {
  if checked == 0 || mismatches != 0 {
    ExitCode::FAILURE
  } else {
    ExitCode::SUCCESS
  }
}

fn main() -> ExitCode {
  let mut stderr = io::stderr().lock();
  let (checked, mismatches) = check_cases(io::stdin().lock(), &mut stderr);
  println!("checked={checked} mismatches={mismatches}");
  exit_code(checked, mismatches)
}

#[cfg(test)]
mod tests {
  use std::io::Cursor;

  use super::*;

  #[test]
  fn matching_cases_report_zero_mismatches_and_succeed() {
    let input = Cursor::new(b"1 1 1\n0 5 0\n7 3 9\n");
    let mut err = Vec::new();
    let (checked, mismatches) = check_cases(input, &mut err);
    assert_eq!((checked, mismatches), (3, 0));
    assert!(err.is_empty());
    assert_eq!(exit_code(checked, mismatches), ExitCode::SUCCESS);
  }

  #[test]
  fn mismatched_case_is_detected_and_fails() {
    let input = Cursor::new(b"7 3 8\n");
    let mut err = Vec::new();
    let (checked, mismatches) = check_cases(input, &mut err);
    assert_eq!((checked, mismatches), (1, 1));
    assert_eq!(String::from_utf8(err).expect("utf8"), "delay=7 tick=3 model=8 rust=9\n");
    assert_eq!(exit_code(checked, mismatches), ExitCode::FAILURE);
  }

  #[test]
  fn empty_input_fails() {
    let input = Cursor::new(b"");
    let mut err = Vec::new();
    let (checked, mismatches) = check_cases(input, &mut err);
    assert_eq!((checked, mismatches), (0, 0));
    assert!(err.is_empty());
    assert_eq!(exit_code(checked, mismatches), ExitCode::FAILURE);
  }
}
