// SPDX-License-Identifier: Apache-2.0
use crate::{merge_group_split, oid};
use check_domain::{
  advance, bind, cache_write_allowed, evidence_verdict, release, Attempt, CheckPlan, CommitSha, EventKind,
  EvidenceVerdict, LaneAssignment, NextestReleaseAsset, Notification, Phase, Platform, Run, Status,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  env::{
    self,
    consts::{ARCH, OS},
  },
  fs::{self, OpenOptions},
  io::{self, Write},
  path::Path,
  process::{Command, Stdio},
};
use std::{error::Error as StdError, result::Result as StdResult, thread::spawn};

mod inventory;
mod unique;
type Error = Box<dyn StdError>;
type Result<T> = StdResult<T, Error>;

pub(super) fn execute(args: &[String]) -> Result<()> {
  let (command, rest) = args.split_first().ok_or("missing command")?;
  match (command.as_str(), rest) {
    | ("check-workflows", [mode]) if mode == "--download" => download(),
    | ("check-workflows", [mode]) if mode == "--doctests" => {
      if !Command::new("cargo").args(["test", "--locked", "--workspace", "--doc"]).status()?.success() {
        return Err("workspace doctests failed".into());
      }
      Ok(())
    },
    | ("check-inventory", []) => inventory::live(None),
    | ("check-inventory", [flag, path]) if flag == "--write-record" => inventory::write_live_record(Path::new(path)),
    | ("check-inventory", [flag, path]) if flag == "--verify-record" => inventory::verify_record(Path::new(path)),
    | ("check-run", [mode, lane]) if mode == "--receipt" => publish(lane),
    | ("check-run", [path]) => inventory::live(Some(Path::new(path))),
    | ("check-run", [flag1, part, flag2, report_path])
      if flag1 == "--partition" && flag2 == "--shard-report" =>
    {
      inventory::run_shard(part, Path::new(report_path))
    },
    | ("check-run", [flag1, flag2, inventory, dest, s1, s2]) if flag1 == "--merge-shards" && flag2 == "--inventory" => {
      inventory::merge_shards(Path::new(dest), &[Path::new(s1), Path::new(s2)], Some(Path::new(inventory)))
    },
    | ("check-run", [flag, dest, s1, s2]) if flag == "--merge-shards" => {
      inventory::merge_shards(Path::new(dest), &[Path::new(s1), Path::new(s2)], None)
    },
    | ("check-run", [flag1, part, flag2, scope_mode, flag3, packages])
      if flag1 == "--merge-group-shard" && flag2 == "--scope-mode" && flag3 == "--packages" =>
    {
      Ok(merge_group_split::run_shard(part, scope_mode, packages)?)
    },
    | ("check-inventory", [cargo, nextest]) => inventory::compare_files(cargo, nextest),
    | ("check-verify", [mode, events @ ..]) if mode == "--progress" => {
      let phase = progress(events)?;
      println!(
        "{}",
        match phase {
          | Phase::TestsComplete | Phase::LintsComplete => "Running".into(),
          | _ => format!("{phase:?}"),
        }
      );
      Ok(())
    },
    | ("check-verify", [mode, cargo, report]) if mode == "--report" => inventory::audit(cargo, report),
    | ("check-verify", [tests, lints]) => verify(tests, lints),
    | ("install-nextest", [archive, dir]) => install(archive, dir),
    | _ => Err("invalid check arguments".into()),
  }
}

fn progress(events: &[String]) -> Result<Phase> {
  let mut phase = Phase::Planned;
  for msg in events {
    let notification = match msg.as_str() {
      | "inventory" => Notification::Inventory,
      | "start" => Notification::Start,
      | "tests" => Notification::Tests,
      | "lints" => Notification::Lints,
      | "cancel" => Notification::Cancel,
      | "verify" => Notification::Verify,
      | "lost" | "crash" | "mismatch" | "stale" | "fail" => Notification::Failure,
      | _ => return Err("unknown notification".into()),
    };
    phase = advance(phase, notification);
  }
  Ok(phase)
}

fn identity(event: &str, id: u64, attempt: u32, sha: &str) -> Result<Run> {
  let event = match event {
    | "push" => EventKind::Push,
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | "workflow_dispatch" => EventKind::Dispatch,
    | "schedule" => EventKind::Schedule,
    | _ => return Err("unsupported event".into()),
  };
  if id == 0 || attempt == 0 || !oid(sha) {
    return Err("invalid run identity".into());
  }
  let sha = CommitSha(u128::from_str_radix(&sha[..32], 16)?, u32::from_str_radix(&sha[32..], 16)?);
  Ok(Run { event, id, attempt: Attempt(attempt), sha })
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
  event: String,
  run: u64,
  attempt: u32,
  sha: String,
  lane: String,
  steps: Vec<String>,
  status: String,
  notifications: Vec<String>,
}

// CHECK_STEPS is the runner's steps context. Never accept conclusion alone:
// continue-on-error can turn a failing outcome into a successful conclusion.
fn publish(name: &str) -> Result<()> {
  let (lane, notifications) = match name {
    | "tests" => (LaneAssignment::Tests, vec!["inventory".into(), "start".into(), "tests".into()]),
    | "lints" => (LaneAssignment::Lints, vec!["lints".into()]),
    | "tools" => (LaneAssignment::Tools, vec!["tools".into()]),
    | _ => return Err("unknown producer".into()),
  };
  let outcomes = unique::parse(&env::var("CHECK_STEPS")?)?;
  let mut steps = vec![];
  for step in CheckPlan::REQUIRED.into_iter().filter(|s| CheckPlan::lane(*s) == lane) {
    let key = format!("{step:?}");
    let outcome = &outcomes[&key];
    if outcome["outcome"] != "success" || outcome["conclusion"] != "success" {
      return Err(format!("unsuccessful step {key}").into());
    }
    steps.push(key);
  }
  let receipt = Receipt {
    event: env::var("GITHUB_EVENT_NAME")?,
    run: env::var("GITHUB_RUN_ID")?.parse()?,
    attempt: env::var("GITHUB_RUN_ATTEMPT")?.parse()?,
    sha: env::var("GITHUB_SHA")?,
    lane: name.into(),
    steps,
    status: "pass".into(),
    notifications,
  };
  identity(&receipt.event, receipt.run, receipt.attempt, &receipt.sha)?;
  println!("{}", serde_json::to_string(&receipt)?);
  Ok(())
}

fn receipt(path: &str, expected: Run, lane: LaneAssignment) -> Result<Status> {
  let r: Receipt = serde_json::from_slice(&fs::read(path)?)?;
  let actual = identity(&r.event, r.run, r.attempt, &r.sha)?;
  if r.lane != format!("{lane:?}").to_lowercase() {
    return Err("wrong producer".into());
  }
  let observed = match lane {
    | LaneAssignment::Tests => progress(&r.notifications)? == Phase::TestsComplete,
    | LaneAssignment::Lints => r.notifications == ["lints"],
    | LaneAssignment::Tools => r.notifications == ["tools"],
  };
  let steps: Vec<_> = r
    .steps
    .iter()
    .map(|name| CheckPlan::REQUIRED.into_iter().find(|s| format!("{s:?}") == *name).ok_or("unknown step"))
    .collect::<StdResult<_, _>>()?;
  let status = match r.status.as_str() {
    | "pass" if observed && CheckPlan::complete(lane, &steps) => Status::Pass,
    | "pass" | "missing" => Status::Missing,
    | "cancelled" => Status::Cancelled,
    | "fail" => Status::Fail,
    | _ => return Err("unknown outcome".into()),
  };
  Ok(bind(expected, actual, status))
}

fn verify(tests: &str, lints: &str) -> Result<()> {
  let run = identity(
    &env::var("GITHUB_EVENT_NAME")?,
    env::var("GITHUB_RUN_ID")?.parse()?,
    env::var("GITHUB_RUN_ATTEMPT")?.parse()?,
    &env::var("GITHUB_SHA")?,
  )?;
  let tests = receipt(tests, run, LaneAssignment::Tests)?;
  let lints = receipt(lints, run, LaneAssignment::Lints)?;
  if evidence_verdict(tests, lints) != EvidenceVerdict::Accept {
    return Err(format!("tests={tests:?} lints={lints:?}").into());
  }
  let cache = cache_write_allowed(run.event, env::var("GITHUB_REF").as_deref() == Ok("refs/heads/main"));
  println!("check-result=success\nfull-check=true\ncache-write={cache}");
  Ok(())
}

fn nextest_asset() -> Result<NextestReleaseAsset> {
  let platform = match (OS, ARCH) {
    | ("linux", "x86_64") if cfg!(target_env = "gnu") => Platform::LinuxX64,
    | ("linux", "aarch64") if cfg!(target_env = "gnu") => Platform::LinuxArm64,
    | ("macos", "x86_64" | "aarch64") => Platform::Darwin,
    | _ => Platform::Unsupported,
  };
  release(platform).ok_or_else(|| "unsupported nextest platform".into())
}

fn download() -> Result<()> {
  let asset = nextest_asset()?;
  let root = env::var("RUNNER_TEMP")?;
  let temp = Path::new(&root);
  let url = format!(
    "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-0.9.154/cargo-nextest-0.9.154-{}.tar.gz",
    asset.target
  );
  let response = Command::new("curl")
    .args(["-q", "--proto", "=https", "--proto-redir", "=https", "-fsSL", "--retry", "3", &url])
    .stderr(Stdio::inherit())
    .output()?;
  if !response.status.success() || response.stdout.is_empty() {
    return Err("nextest download failed".into());
  }
  fs::File::create_new(temp.join("nextest.tar.gz"))?.write_all(&response.stdout)?;
  let bin = temp.join("nextest-bin");
  fs::create_dir(&bin)?;
  writeln!(OpenOptions::new().append(true).open(env::var("GITHUB_PATH")?)?, "{}", bin.display())?;
  Ok(())
}

fn install(archive: &str, dir: &str) -> Result<()> {
  let asset = nextest_asset()?;
  let bytes = fs::read(archive)?;
  if format!("{:x}", Sha256::digest(&bytes)) != asset.sha256 {
    return Err(format!("nextest 0.9.154 {} digest mismatch", asset.target).into());
  }
  // Extract the verified bytes, never reopen a mutable cache path.
  let mut child =
    Command::new("tar").args(["-xzOf", "-", "cargo-nextest"]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
  let mut input = child.stdin.take().ok_or("tar stdin")?;
  let writer = spawn(move || input.write_all(&bytes));
  let output = child.wait_with_output()?;
  writer.join().map_err(|_| "archive write failed")??;
  if !output.status.success() || output.stdout.is_empty() {
    return Err("archive extraction failed".into());
  }
  let path = Path::new(dir).join("cargo-nextest");
  let mut file = OpenOptions::new().write(true).create_new(true).open(&path)?;
  file.write_all(&output.stdout)?;
  executable(&file)?;
  println!("{}", path.display());
  Ok(())
}

#[cfg(unix)]
fn executable(file: &fs::File) -> io::Result<()> {
  file.set_permissions(fs::Permissions::from_mode(0o755))
}
#[cfg(not(unix))]
fn executable(_: &fs::File) -> io::Result<()> {
  Err(io::Error::other("unsupported platform"))
}
