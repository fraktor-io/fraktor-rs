// SPDX-License-Identifier: Apache-2.0

use std::{
  hint::black_box,
  time::{Duration, Instant},
};

use super::{
  counting_allocator::HeapCounters,
  measurement::Plan,
  parse,
  process_usage::ProcessUsage,
  trial_report::{json, read_trial, write_trial, Trial},
  Task,
};

const MIB: usize = 1024 * 1024;

fn parsed(args: &[&str]) -> Result<(bool, Task), String> {
  parse(args.iter().map(|arg| (*arg).to_owned()))
}

#[test]
fn reads_the_command_line() {
  assert_eq!(parsed(&[]), Ok((false, Task::All("resource-results.json".into()))));
  assert_eq!(parsed(&["--smoke", "--output", "x.json"]), Ok((true, Task::All("x.json".into()))));
  assert_eq!(parsed(&["--impl", "actix"]), Ok((false, Task::One("actix".into()))));
  for (args, reason) in [
    (&["--impl"][..], "--impl needs a value"),
    (&["--impl", "actix", "--output", "x"], "takes no --output"),
    (&["--fast"], "unknown argument \"--fast\""),
  ] {
    assert!(parsed(args).unwrap_err().contains(reason), "{args:?}");
  }
}

/// One test, because the counters belong to the whole process.
#[test]
fn counts_the_heap_and_the_operating_system_charges() {
  let before = HeapCounters::read();
  let mut block = Vec::<u8>::with_capacity(MIB);
  black_box(&mut block).reserve_exact(64 * MIB);
  black_box(&mut block).resize(64 * MIB, 1);
  let held = HeapCounters::read();
  let near = |bytes: u64, mebibytes: u64| bytes.abs_diff(mebibytes * MIB as u64) < MIB as u64 / 2;
  assert!(near(held.live_bytes - before.live_bytes, 64), "{before:?} {held:?}");
  assert!(near(held.alloc_bytes - before.alloc_bytes, 65), "{before:?} {held:?}");
  drop(block);
  let after = HeapCounters::read();
  assert!(near(after.dealloc_bytes - before.dealloc_bytes, 65), "{before:?} {after:?}");
  assert!(near(after.peak_bytes - before.live_bytes, 64), "{before:?} {after:?}");

  // 64 MiB were touched. A wrong unit of `ru_maxrss` is wrong by a factor of 1024.
  let usage = ProcessUsage::read();
  assert!((64 * 1024..1024 * 1024).contains(&usage.max_rss_kib), "{usage:?}");
  let start = Instant::now();
  while start.elapsed() < Duration::from_millis(200) {
    black_box(());
  }
  let later = ProcessUsage::read();
  let user = later.user - usage.user;
  assert!((Duration::from_millis(20)..Duration::from_secs(2)).contains(&user), "{user:?}");
}

const FIGURES: [&str; 22] = [
  "bytes_per_actor",
  "allocs_per_actor",
  "ping_pong_allocs_per_msg",
  "ping_pong_bytes_per_msg",
  "tell_throughput_allocs_per_msg",
  "tell_throughput_bytes_per_msg",
  "peak_bytes",
  "post_stop_live_bytes",
  "max_rss_kib",
  "idle_cpu_pct",
  "ping_pong_cpu_pct",
  "ping_pong_cpu_ms_per_1m_msg",
  "ping_pong_sys_ratio_pct",
  "ping_pong_ns_per_msg",
  "tell_throughput_cpu_pct",
  "tell_throughput_cpu_ms_per_1m_msg",
  "tell_throughput_sys_ratio_pct",
  "tell_throughput_ns_per_msg",
  "mpsc_contention_cpu_pct",
  "mpsc_contention_cpu_ms_per_1m_msg",
  "mpsc_contention_sys_ratio_pct",
  "mpsc_contention_ns_per_msg",
];

fn trial(value: f64) -> Trial {
  read_trial("actix", &write_trial("actix", &FIGURES.map(|name| (name, value))))
}

#[test]
fn a_trial_without_every_finite_figure_is_a_failure() {
  assert_eq!(trial(-0.25).unwrap()["post_stop_live_bytes"], -0.25);
  assert_eq!(trial(f64::NAN), Err("the trial printed the figure \"bytes_per_actor\":NaN".into()));
  let short = write_trial("actix", &[("bytes_per_actor", 1.0)]);
  assert_eq!(read_trial("actix", &short), Err("the trial printed no allocs_per_actor".into()));
  assert_eq!(read_trial("xtra", &short), Err(format!("the trial printed {short:?}")));
}

#[test]
fn a_failed_trial_is_counted_and_named_but_not_measured() {
  let trials = vec![trial(100.0), Err("no \"reply\"\nafter 30s".into()), trial(300.0), trial(200.0)];
  let json = json(&Plan::smoke(), &[("actix", trials), ("xtra", vec![Err("exit status: 1".into())])]);
  let executions = r#""total":4,"ok":3,"ko":1,"ko_pct":25"#;
  let figures = r#""min":100,"p50":200,"p75":250,"p90":280,"p95":290,"p99":298,"max":300,"mean":200,"stddev":100"#;
  let row = |metric: &str, rate: &str| format!("{metric},{executions},\"req_per_s\":{rate},{figures}}}");
  assert!(json.contains(&row(r#""metric":"bytes_per_actor","unit":"bytes/actor""#, "null")), "{json}");
  // 200 ns per message are 5 million messages per second.
  assert!(json.contains(&row(r#""metric":"ping_pong_cpu_pct","unit":"%""#, "5000000")), "{json}");
  assert!(json.contains(r#""total":1,"ok":0,"ko":1,"ko_pct":100,"req_per_s":null,"min":null"#), "{json}");
  assert!(json.contains(r#"{"implementation":"actix","trial":2,"reason":"no \"reply\" after 30s"}"#), "{json}");
}
