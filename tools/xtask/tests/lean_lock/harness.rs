// SPDX-License-Identifier: Apache-2.0
//! Reusable scratch-workspace harness and Unix process helpers for `lean_lock` integration tests.

use std::{
  env,
  ffi::CString,
  fs::{self, File, OpenOptions},
  io::{self, Read},
  os::unix::{ffi::OsStrExt, fs::PermissionsExt, io::AsRawFd, process::CommandExt},
  path::{Path, PathBuf},
  process::{Child, Command, ExitStatus, Output, Stdio},
  thread,
  time::{Duration, Instant},
};

use retry_backoff_domain::{BackoffPolicy, BackoffSchedule};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

const BUILD_SH: &str = include_str!("../../../lean/scripts/build.sh");

pub fn real_ps() -> &'static str {
  if Path::new("/bin/ps").is_file() {
    "/bin/ps"
  } else {
    "/usr/bin/ps"
  }
}

/// Scales `base` using a parsed factor: positive values below `1.0` clamp to `1.0`, non-positive /
/// non-finite / unparseable values fall back to `1.0`, and overflow saturates to `Duration::MAX`.
pub fn dilate_with(base: Duration, raw: Option<&str>) -> Duration {
  let factor =
    raw.and_then(|v| v.parse::<f64>().ok()).filter(|v| v.is_finite() && *v > 0.0).map(|v| v.max(1.0)).unwrap_or(1.0);
  Duration::try_from_secs_f64(base.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

pub fn dilated(base: Duration) -> Duration {
  let raw = env::var("FRAKTOR_TEST_TIME_FACTOR").ok();
  dilate_with(base, raw.as_deref())
}

const POLL_BACKOFF_POLICY: BackoffPolicy = BackoffPolicy::unbounded(10, 250, 2);

fn next_poll_sleep(backoff: &mut BackoffSchedule, remaining: Duration) -> Duration {
  let raw = Duration::from_millis(backoff.next_delay_ms(None).unwrap_or(POLL_BACKOFF_POLICY.max_delay_ms));
  raw.min(remaining)
}

/// Polls `condition` using bounded exponential backoff (`10ms -> 250ms`, capped to remaining
/// deadline) scaled by `FRAKTOR_TEST_TIME_FACTOR`.
pub fn wait_until(timeout: Duration, message: &str, mut condition: impl FnMut() -> bool) {
  let deadline = Instant::now() + dilated(timeout);
  let mut backoff = BackoffSchedule::new(POLL_BACKOFF_POLICY);
  while !condition() {
    let now = Instant::now();
    assert!(now < deadline, "{message}");
    let remaining = deadline.saturating_duration_since(now);
    thread::sleep(next_poll_sleep(&mut backoff, remaining));
  }
}

pub fn wait_exit(child: &mut Child, timeout: Duration, message: &str) -> ExitStatus {
  let deadline = Instant::now() + dilated(timeout);
  let mut backoff = BackoffSchedule::new(POLL_BACKOFF_POLICY);
  loop {
    if let Some(status) = child.try_wait().expect("try_wait child") {
      return status;
    }
    let now = Instant::now();
    assert!(now < deadline, "{message}");
    let remaining = deadline.saturating_duration_since(now);
    thread::sleep(next_poll_sleep(&mut backoff, remaining));
  }
}

/// Runs `cmd` and collects stdout/stderr under a dilated timeout with `ChildGuard` cleanup.
pub fn run_output_with_timeout(cmd: &mut Command, timeout: Duration, message: &str) -> Output {
  let child = cmd.stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().expect("spawn command for output");
  let mut guard = ChildGuard::new(child);
  let mut stdout_pipe = guard.child_mut().stdout.take().expect("piped stdout");
  let mut stderr_pipe = guard.child_mut().stderr.take().expect("piped stderr");
  let stdout_reader = thread::spawn(move || {
    let mut buf = Vec::new();
    let _read = stdout_pipe.read_to_end(&mut buf);
    buf
  });
  let stderr_reader = thread::spawn(move || {
    let mut buf = Vec::new();
    let _read = stderr_pipe.read_to_end(&mut buf);
    buf
  });
  let status = guard.wait_status(timeout, message);
  let stdout = stdout_reader.join().unwrap_or_default();
  let stderr = stderr_reader.join().unwrap_or_default();
  Output { status, stdout, stderr }
}

/// Ensures a marker file exists on drop so waiting test workers always release cleanly on panic.
pub struct TouchOnDrop(pub PathBuf);

impl Drop for TouchOnDrop {
  fn drop(&mut self) {
    if !self.0.exists() {
      let _created = fs::write(&self.0, "");
    }
  }
}
pub fn create_fifo(path: &Path) -> File {
  let cpath = CString::new(path.as_os_str().as_bytes()).expect("fifo path has no interior NUL");
  let rc = unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) };
  assert_eq!(rc, 0, "mkfifo failed: {}", io::Error::last_os_error());
  // Opening read-write prevents open() from blocking and avoids EPIPE if writers arrive late.
  OpenOptions::new().read(true).write(true).open(path).expect("open fifo read-write")
}

pub fn send_signal(pid: i32, sig: i32) {
  unsafe {
    let _rc = libc::kill(pid, sig);
  }
}

pub fn kill_group(pgid: i32) {
  unsafe {
    let _rc = libc::kill(-pgid, libc::SIGKILL);
  }
}

pub fn is_alive_non_zombie(pid: i32) -> bool {
  if unsafe { libc::kill(pid, 0) } != 0 {
    return false;
  }
  let Ok(out) = Command::new(real_ps()).args(["-p", &pid.to_string(), "-o", "stat="]).output() else {
    return true;
  };
  if !out.status.success() {
    return false;
  }
  let stat = String::from_utf8_lossy(&out.stdout);
  let trimmed = stat.trim();
  !trimmed.is_empty() && !trimmed.starts_with('Z')
}

pub fn try_flock_exclusive(path: &Path) -> io::Result<File> {
  let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
  if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
    return Err(io::Error::last_os_error());
  }
  Ok(file)
}

pub fn hold_flock_exclusive(path: &Path) -> File {
  let file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path).unwrap();
  assert_eq!(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX) }, 0, "failed to acquire lock");
  file
}

/// Ensures a spawned child process is terminated and reaped on drop.
pub struct ChildGuard {
  child: Option<Child>,
}

impl ChildGuard {
  pub fn new(child: Child) -> Self {
    Self { child: Some(child) }
  }

  pub fn id(&self) -> i32 {
    self.child.as_ref().expect("child already taken").id() as i32
  }

  pub fn child_mut(&mut self) -> &mut Child {
    self.child.as_mut().expect("child already taken")
  }

  pub fn take_stderr(&mut self) -> Option<std::process::ChildStderr> {
    self.child_mut().stderr.take()
  }

  pub fn wait_status(&mut self, timeout: Duration, message: &str) -> ExitStatus {
    wait_exit(self.child_mut(), timeout, message)
  }
}

impl Drop for ChildGuard {
  fn drop(&mut self) {
    if let Some(mut child) = self.child.take() {
      if child.try_wait().ok().flatten().is_none() {
        let pid = child.id() as i32;
        send_signal(pid, libc::SIGTERM);
        let deadline = Instant::now() + dilated(Duration::from_secs(60));
        let mut backoff = BackoffSchedule::new(POLL_BACKOFF_POLICY);
        while child.try_wait().ok().flatten().is_none() {
          let now = Instant::now();
          if now >= deadline {
            let _killed = child.kill();
            break;
          }
          thread::sleep(next_poll_sleep(&mut backoff, deadline.saturating_duration_since(now)));
        }
      }
      let _reaped = child.wait();
    }
  }
}

pub struct PgidGuard(pub i32);

impl Drop for PgidGuard {
  fn drop(&mut self) {
    kill_group(self.0);
  }
}

pub struct PidGuard(pub i32);

impl Drop for PidGuard {
  fn drop(&mut self) {
    send_signal(self.0, libc::SIGKILL);
  }
}

pub fn spawn_zombie_in_group(pgid: i32) -> ChildGuard {
  let mut cmd = Command::new("true");
  unsafe {
    cmd.pre_exec(move || {
      if libc::setpgid(0, pgid) != 0 {
        return Err(io::Error::last_os_error());
      }
      Ok(())
    });
  }
  ChildGuard::new(cmd.spawn().expect("spawn zombie in group"))
}

pub struct ScratchLean {
  _dir: TempDir,
  pub root: PathBuf,
  pub lean: PathBuf,
  pub bin: PathBuf,
  pub log: PathBuf,
  pub lock: PathBuf,
  pub xtask: PathBuf,
}

impl ScratchLean {
  pub fn new() -> Self {
    let dir = TempDir::new().expect("create tempdir");
    let root = dir.path().canonicalize().unwrap_or_else(|_| dir.path().to_path_buf());
    let lean = root.join("lean");
    fs::create_dir_all(lean.join("scripts")).unwrap();
    let script = lean.join("scripts/build.sh");
    fs::write(&script, BUILD_SH).unwrap();
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
    fs::write(lean.join("Proof.lean"), "theorem t : True := trivial\n").unwrap();
    let bin = root.join("bin");
    fs::create_dir_all(&bin).unwrap();
    let log = root.join("calls.log");
    let lock = root.join("lean.lock");
    let xtask = PathBuf::from(xtask_cli().get_program());
    fs::create_dir_all(lean.join("targets")).unwrap();
    fs::write(lean.join("targets/RoundUp.json"), "{}\n").unwrap();

    let harness = Self { _dir: dir, root, lean, bin, log, lock, xtask };
    harness.fake("lake", &harness.recorder("lake"));
    let prime = harness.build(&["lake", "build"], &[("GITHUB_ACTIONS", "true")]);
    assert!(prime.status.success(), "prime failed: {}", String::from_utf8_lossy(&prime.stderr));
    if harness.log.exists() {
      fs::remove_file(&harness.log).unwrap();
    }
    harness
  }

  pub fn recorder(&self, name: &str) -> String {
    format!("#!/bin/sh\necho \"{name} $*\" >> \"{}\"\n", self.log.display())
  }

  pub fn fake(&self, name: &str, body: &str) {
    let path = self.bin.join(name);
    fs::write(&path, body).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
  }

  pub fn build_command(&self, args: &[&str], extra_env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new("bash");
    cmd.arg(self.lean.join("scripts/build.sh")).args(args);
    self.apply_env(&mut cmd, extra_env);
    cmd
  }

  pub fn xtask_lock_command(&self, args: &[&str], extra_env: &[(&str, &str)]) -> Command {
    let mut cmd = Command::new(&self.xtask);
    cmd.arg("lean-lock").args(args);
    self.apply_env(&mut cmd, extra_env);
    cmd
  }

  fn apply_env(&self, cmd: &mut Command, extra_env: &[(&str, &str)]) {
    let base_path = env::var("PATH").unwrap_or_default();
    cmd
      .env_remove("GITHUB_ACTIONS")
      .env_remove("AENEAS_DIR")
      .env_remove("FRAKTOR_LEAN_LOCK_HELD")
      .env_remove("FRAKTOR_LEAN_CANCEL_SECONDS")
      .env("PATH", format!("{}:{base_path}", self.bin.display()))
      .env("FRAKTOR_LEAN_LOCK_FILE", &self.lock)
      .env("FRAKTOR_LEAN_XTASK_BIN", &self.xtask);
    for (k, v) in extra_env {
      cmd.env(k, v);
    }
  }

  pub fn build(&self, args: &[&str], extra_env: &[(&str, &str)]) -> Output {
    let mut cmd = self.build_command(args, extra_env);
    run_output_with_timeout(&mut cmd, Duration::from_secs(60), "build.sh timed out")
  }

  pub fn spawn_build(&self, args: &[&str], extra_env: &[(&str, &str)], stderr: Stdio) -> ChildGuard {
    let child =
      self.build_command(args, extra_env).stdout(Stdio::null()).stderr(stderr).spawn().expect("spawn build.sh");
    ChildGuard::new(child)
  }

  pub fn calls(&self) -> Vec<String> {
    if !self.log.exists() {
      return Vec::new();
    }
    fs::read_to_string(&self.log).unwrap().lines().map(ToOwned::to_owned).collect()
  }
}

pub fn read_pid(path: &Path) -> Option<i32> {
  fs::read_to_string(path).ok()?.trim().parse::<i32>().ok()
}

pub fn strip_lean_block_comments(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  let bytes = text.as_bytes();
  let mut idx = 0;
  let mut depth = 0usize;
  while idx < bytes.len() {
    if idx + 1 < bytes.len() && bytes[idx] == b'/' && bytes[idx + 1] == b'-' {
      depth += 1;
      idx += 2;
    } else if depth > 0 && idx + 1 < bytes.len() && bytes[idx] == b'-' && bytes[idx + 1] == b'/' {
      depth -= 1;
      idx += 2;
    } else if depth == 0 {
      out.push(bytes[idx] as char);
      idx += 1;
    } else {
      idx += 1;
    }
  }
  out
}
