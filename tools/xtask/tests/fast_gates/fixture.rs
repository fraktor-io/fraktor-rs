// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  os::unix::{fs::symlink, process::CommandExt},
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
  thread,
  time::{Duration, Instant},
};

use tempfile::{tempdir, TempDir};

pub const ALL: &str = "public-api python ledger license hygiene aislop";
pub const REGULAR: &str = "public-api python ledger license hygiene";
pub const RUST: &str = "public-api license hygiene aislop";
pub const LEDGER_RUST: &str = "public-api ledger license hygiene aislop";
pub const PUBLIC: &str = "uv run python3 scripts/check_public_hygiene.py";
pub const PREPARE: &str = "PEKKO_SOURCE_SKIP_NPM=1 prepare_pekko_source.sh";
pub const PREPARE_WITH_NPM: &str = "PEKKO_SOURCE_SKIP_NPM=0 prepare_pekko_source.sh";
pub const ORIGINS: &str = "uv run --with pyyaml python3 tools/license-headers/check_changed_origins.py";
pub const HYGIENE: &str = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- src-hygiene";
pub fn require_call(log: &str, call: &str) {
  assert!(log.lines().any(|line| line == call), "missing command: {call}\n{log}");
}
pub const GATES: [(&str, &str); 6] = [
  ("public-api", "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- public-api-coverage"),
  ("python", "uv run --with pyyaml python3 scripts/local_rust_pause_guard_test.py"),
  ("ledger", "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- pekko-differences"),
  (
    "license",
    "uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv",
  ),
  ("hygiene", HYGIENE),
  ("aislop", "npm run check:aislop"),
];

fn checked(cmd: &mut Command) -> String {
  let out = cmd.output().unwrap();
  assert_eq!(out.status.code(), Some(0), "{cmd:?} {}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap()
}

fn recorder() -> PathBuf {
  static TOOL: OnceLock<TempDir> = OnceLock::new();
  TOOL
    .get_or_init(|| {
      let dir = tempdir().unwrap();
      checked(
        Command::new("rustc")
          .args(["--edition=2021", "-Ccodegen-units=1", "tests/fast_gates/tool.rs", "-o"])
          .arg(dir.path().join("tool")),
      );
      dir
    })
    .path()
    .join("tool")
}

pub struct Repo {
  dir:         TempDir,
  pub command: Command,
  pub tests:   Vec<String>,
}

pub fn write(root: &Path, name: &str, text: &str) {
  let file = root.join(name);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

impl Repo {
  pub fn new() -> Self {
    let dir = tempdir().unwrap();
    let bin = dir.path().join("bin");
    let root = dir.path().join("repo");
    fs::create_dir_all(root.join("node_modules")).unwrap();
    fs::create_dir(&bin).unwrap();
    for tool in ["python3", "uv", "node", "npm", "rustup", "cargo", "bash"] {
      symlink(recorder(), bin.join(tool)).unwrap();
    }
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    fs::copy(repo.join("Makefile.toml"), root.join("Makefile.toml")).unwrap();
    for file in [
      "check_fast_gates.sh",
      "local_rust_pause_guard.py",
      "select_fast_gates.py",
      "select_fast_gates_inputs.py",
      "select_fast_gates_ledger.py",
      "select_fast_gates_git.py",
    ] {
      let path = format!("scripts/{file}");
      write(&root, &path, &fs::read_to_string(repo.join(&path)).unwrap());
    }
    let tests = checked(Command::new("python3").current_dir(&repo).args([
      "scripts/select_fast_gates.py",
      "--all",
      "--python-tests",
    ]));
    let tracked = checked(Command::new("git").current_dir(&repo).args(["ls-files", "*_test.py"]));
    for name in tests.lines().chain(tracked.lines()) {
      write(&root, name, "");
    }
    write(&root, ".gitignore", "/node_modules/\n/pekko/\n");
    write(&root, "crates/a/src/lib.rs", "initial");
    write(&root, "docs/pekko-differences/219.yaml", "initial");
    write(&root, "docs/licensed.md", "initial");
    write(&root, "docs/design/issue-206-file-origin.tsv", "path\torigin\ndocs/licensed.md\tother\n");
    write(dir.path(), "pause", r#"{"active":false}"#);
    let path = env::var_os("PATH").unwrap();
    let mut command = Command::new("/bin/bash");
    command
      .current_dir(&root)
      .env_clear()
      .env("HOME", dir.path())
      .env("GITHUB_ACTIONS", "")
      .env("TEST_CALLS", dir.path().join("calls"))
      .env("FRAKTOR_LOCAL_RUST_PAUSE_FILE", dir.path().join("pause"))
      .env("FAST_GATES_JOBS", "2")
      .env("TEST_PATH", &path)
      .env("CARGO_MAKE_DISABLE_UPDATE_CHECK", "true")
      .env("PYTHONDONTWRITEBYTECODE", "1")
      .env("TEST_PYTHON", super::executable("python3"))
      .env("TEST_FAST_GATES_RUNNER", workflow_verify::xtask_cli().get_program())
      .env("PATH", env::join_paths(std::iter::once(bin).chain(env::split_paths(&path))).unwrap());
    if let Some(uv) = env::split_paths(&path).map(|p| p.join("uv")).find(|p| p.is_file()) {
      command.env("TEST_UV", &uv).env("UV_CACHE_DIR", checked(Command::new(uv).args(["cache", "dir"])).trim());
    }
    let db = Self { dir, command, tests: tests.lines().map(str::to_owned).collect() };
    db.git(&["init", "-q", "-b", "main"]);
    db.base();
    db.git(&["switch", "-qc", "topic"]);
    db
  }

  pub fn root(&self) -> PathBuf {
    self.dir.path().join("repo")
  }

  pub fn file(&self, name: &str) -> PathBuf {
    self.dir.path().join(name)
  }

  pub fn write(&self, name: &str, text: &str) {
    write(&self.root(), name, text);
  }

  pub fn git(&self, args: &[&str]) {
    checked(
      Command::new("git")
        .current_dir(self.root())
        .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
        .args(args),
    );
  }

  pub fn commit(&self) {
    self.git(&["add", "-A"]);
    self.git(&["commit", "-qm", "fixture"]);
  }

  pub fn base(&self) {
    self.commit();
    self.git(&["update-ref", "refs/remotes/origin/main", "HEAD"]);
  }

  pub fn change(&self, name: &str, check: impl FnOnce(&Self)) {
    let path = self.root().join(name);
    let before = fs::read(&path).ok();
    self.write(name, "changed\n");
    check(self);
    if let Some(data) = before {
      fs::write(path, data).unwrap()
    } else {
      fs::remove_file(path).unwrap()
    }
  }

  pub fn run(&self, args: &[&str]) -> (Output, String) {
    self.run_script("scripts/check_fast_gates.sh", args, 30.0)
  }

  pub fn run_script(&self, script: &str, args: &[&str], seconds: f64) -> (Output, String) {
    fs::write(self.file("calls"), "").unwrap();
    let mut cmd = Command::new(self.command.get_program());
    cmd.arg(script).current_dir(self.root()).env_clear();
    for (key, val) in self.command.get_envs() {
      if let Some(value) = val {
        cmd.env(key, value);
      }
    }
    let stdout = self.file("stdout");
    let stderr = self.file("stderr");
    let mut child = cmd
      .args(args)
      .process_group(0)
      .stdout(fs::File::create(&stdout).unwrap())
      .stderr(fs::File::create(&stderr).unwrap())
      .spawn()
      .unwrap();
    let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").map_or(1.0, |s| s.parse::<f64>().unwrap());
    let limit = Duration::from_secs_f64(seconds * factor);
    let start = Instant::now();
    let status = loop {
      if let Some(status) = child.try_wait().unwrap() {
        break status;
      }
      if start.elapsed() >= limit {
        // Kill the whole gate group, including any blocked workers, before reaping the shell.
        let group = format!("-{}", child.id());
        let killed = Command::new("/bin/kill").args(["-KILL", &group]).status().unwrap();
        if !killed.success() {
          child.kill().unwrap();
        }
        child.wait().unwrap();
        panic!("{script} {args:?} timed out after {limit:?} (group {group}, kill {killed})");
      }
      thread::sleep(Duration::from_millis(10));
    };
    let out = Output { status, stdout: fs::read(stdout).unwrap(), stderr: fs::read(stderr).unwrap() };
    (out, fs::read_to_string(self.file("calls")).unwrap())
  }

  pub fn success(&self, args: &[&str]) -> String {
    let (out, log) = self.run(args);
    assert!(
      !String::from_utf8_lossy(&out.stderr).contains("could not read ledger"),
      "{}",
      String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(out.status.code(), Some(0), "{}", String::from_utf8_lossy(&out.stderr));
    log
  }

  pub fn expect(&self, args: &[&str], gates: &str) -> String {
    let log = self.success(args);
    let has = |s| log.lines().any(|l| l == s);
    let selected = |g| gates.split_whitespace().any(|name| name == g);
    for (gate, call) in GATES {
      assert_eq!(has(call), selected(gate), "{gate}: {log}");
    }
    assert_eq!(has("uv run python3 scripts/check_test_time_factor.py"), selected("hygiene"));
    // aislop alone reads node_modules, so every other run prepares pekko/ without `npm ci`.
    let prepares = (selected("ledger") || selected("license")) && !self.root().join("pekko/.git").exists();
    assert_eq!(has(PREPARE), prepares && !selected("aislop"), "{log}");
    assert_eq!(has(PREPARE_WITH_NPM), prepares && selected("aislop"), "{log}");
    log
  }
}
