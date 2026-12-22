// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::Value;
use tempfile::tempdir;
use wasm32_check_domain::{verdict, Mode, Package, Role};

// The CI workflow replay package and xtask both run this test.
fn cli() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

/// A change to the workspace the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// A host adaptor is reached through another workspace package, not directly.
  IndirectHost,
  /// A feature named `std` stands where the dependency on a host adaptor was, so the graph reaches
  /// none, as in `fraktor-examples`.
  StdFeatureOnly,
  /// The package name carries one more word, `-bench`, than its role's shape.
  ExtraWord,
  /// A testkit's dependency on a host adaptor is dropped, so its graph reaches none, as in
  /// `fraktor-remote-testkit`.
  TestkitWithoutHost,
  /// A package's `zstd-sys` dependency is dropped, so its graph no longer reaches native C.
  NativeCDropped,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

/// A workspace of the given members, each a library at `<name>/` with `manifest` after its
/// `[package]` table and `lib`, and the repository's toolchain. Extra path dependencies live
/// outside `[workspace] members` (excluded from workspace enumeration, like external crates such as
/// `zstd-sys`).
fn workspace_with_external(root: &Path, members: &[(&str, &str, &str)], external: &[(&str, &str, &str)]) {
  let names: Vec<_> = members.iter().map(|(name, ..)| format!("\"{name}\"")).collect();
  let excluded: Vec<_> = external.iter().map(|(name, ..)| format!("\"{name}\"")).collect();
  let exclude_line = if excluded.is_empty() { String::new() } else { format!("exclude = [{}]\n", excluded.join(", ")) };
  write(
    root,
    "Cargo.toml",
    &format!("[workspace]\nmembers = [{}]\n{exclude_line}resolver = \"2\"\n", names.join(", ")),
  );
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let toolchain = manifest.ancestors().map(|dir| dir.join("rust-toolchain.toml")).find(|file| file.is_file()).unwrap();
  fs::copy(toolchain, root.join("rust-toolchain.toml")).unwrap();
  for (name, manifest, lib) in members.iter().chain(external.iter()) {
    let manifest = format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n{manifest}");
    write(root, &format!("{name}/Cargo.toml"), &manifest);
    write(root, &format!("{name}/src/lib.rs"), lib);
  }
  let lock = Command::new(env!("CARGO")).args(["generate-lockfile", "--offline"]).current_dir(root).output().unwrap();
  assert!(lock.status.success(), "{}", String::from_utf8_lossy(&lock.stderr));
}

fn workspace(root: &Path, members: &[(&str, &str, &str)]) {
  workspace_with_external(root, members, &[]);
}

fn run_cli(root: &Path, args: &[&str]) -> Output {
  Command::new(cli()).arg("wasm32-check").args(args).current_dir(root).output().unwrap()
}

fn role(name: &str) -> Option<Role> {
  match name {
    | "layer" => Some(Role::Layer),
    | "adaptor" => Some(Role::Adaptor),
    | "host-adaptor" => Some(Role::HostAdaptor),
    | "testkit" => Some(Role::Testkit),
    | "bundle" => Some(Role::Bundle),
    | _ => None,
  }
}

fn facts(state: &Value) -> Package {
  let current = &state["current"];
  let mode = if current["mode"] == "default" { Mode::Default } else { Mode::NoDefault };
  let reaches_host = current["reachesHost"].as_bool().unwrap();
  let reaches_native_c = current["reachesNativeC"].as_bool().unwrap();
  Package { role: role(current["role"].as_str().unwrap()), mode, reaches_host, reaches_native_c }
}

/// A package name of the role's shape.
fn package_name(role: &str) -> &'static str {
  match role {
    | "layer" => "fraktor-probe-kernel",
    | "adaptor" => "fraktor-probe-adaptor-zstd",
    | "host-adaptor" => "fraktor-probe-adaptor-std",
    | "testkit" => "fraktor-probe-testkit",
    | "bundle" => "fraktor-probe",
    | _ => "fraktor-probe-kernel-bench",
  }
}

const HOST: &str = "fraktor-host-adaptor-tokio";
const RELAY: &str = "fraktor-relay-kernel";
const ZSTD_SYS: &str = "zstd-sys";

fn dependency(name: &str) -> String {
  format!("[dependencies]\n{name} = {{ path = \"../{name}\" }}\n")
}

fn dependencies(names: &[&str]) -> String {
  if names.is_empty() {
    return String::new();
  }
  let mut out = String::from("[dependencies]\n");
  for name in names {
    out.push_str(&format!("{name} = {{ path = \"../{name}\" }}\n"));
  }
  out
}

/// Builds a workspace holding the package of one trace state, a host adaptor, a layer that depends
/// on it, and an external `zstd-sys` package, then returns the code `--plan` prints for the
/// package's mode.
fn observe(state: &Value, mutant: Mutant, root: &Path) -> String {
  let current = &state["current"];
  let mut name = package_name(current["role"].as_str().unwrap()).to_string();
  if mutant == Mutant::ExtraWord && !name.ends_with("-bench") {
    name.push_str("-bench");
  }
  let testkit = current["role"] == "testkit";
  let reaches_host = current["reachesHost"].as_bool().unwrap();
  let reaches_native_c = current["reachesNativeC"].as_bool().unwrap();
  let mut deps = vec![];
  let mut features = String::new();
  match (reaches_host, mutant) {
    | (true, Mutant::TestkitWithoutHost) if testkit => {},
    | (true, Mutant::StdFeatureOnly) => features = "[features]\ndefault = [\"std\"]\nstd = []\n".to_string(),
    | (true, _) => deps.push(HOST),
    | (false, Mutant::IndirectHost) => deps.push(RELAY),
    | (false, _) => {},
  }
  if reaches_native_c && mutant != Mutant::NativeCDropped {
    deps.push(ZSTD_SYS);
  }
  let manifest = format!("{}{features}", dependencies(&deps));
  let (host, relay) = (String::new(), dependency(HOST));
  workspace_with_external(
    root,
    &[(&name, &manifest, "#![no_std]\n"), (HOST, &host, "\n"), (RELAY, &relay, "#![no_std]\n")],
    &[(ZSTD_SYS, "", "#![no_std]\n")],
  );
  let output = run_cli(root, &["--plan"]);
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let mode = if current["mode"] == "default" { "default" } else { "--no-default-features" };
  let head = format!("{name} {mode}: ");
  let line = stdout.lines().chain(stderr.lines()).find_map(|line| line.strip_prefix(head.as_str()));
  let line = line.unwrap_or_else(|| panic!("exit {:?}: {stdout}{stderr}", output.status.code()));
  line.strip_prefix("excluded ").unwrap_or(line).split(' ').next().unwrap().to_string()
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/wasm32_check.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 48);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = verdict(facts(state)).code();
    if domain != expected {
      let (expected, actual) = (expected.to_string(), domain.to_string());
      return Err(Divergence { step, action, field: "domain", expected, actual });
    }
    let root = tempdir().unwrap();
    let actual = observe(state, mutant, root.path());
    if actual != expected {
      return Err(Divergence { step, action, field: "verdict", expected: expected.to_string(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_wasm32_check_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn indirect_host_diverges() {
  let divergence = Divergence {
    step:     5,
    action:   "step",
    field:    "verdict",
    expected: "check".to_string(),
    actual:   "host-bundle".to_string(),
  };
  assert_eq!(replay(Mutant::IndirectHost), Err(divergence));
}

#[test]
fn std_feature_only_diverges() {
  let divergence = Divergence {
    step:     1,
    action:   "step",
    field:    "verdict",
    expected: "host-bundle".to_string(),
    actual:   "check".to_string(),
  };
  assert_eq!(replay(Mutant::StdFeatureOnly), Err(divergence));
}

#[test]
fn testkit_without_host_diverges() {
  let divergence = Divergence {
    step:     3,
    action:   "step",
    field:    "verdict",
    expected: "host-testkit".to_string(),
    actual:   "check".to_string(),
  };
  assert_eq!(replay(Mutant::TestkitWithoutHost), Err(divergence));
}

#[test]
fn extra_word_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "verdict",
    expected: "check".to_string(),
    actual:   "unclassified".to_string(),
  };
  assert_eq!(replay(Mutant::ExtraWord), Err(divergence));
}

#[test]
fn native_c_dropped_diverges() {
  let divergence = Divergence {
    step:     6,
    action:   "step",
    field:    "verdict",
    expected: "native-c".to_string(),
    actual:   "check".to_string(),
  };
  assert_eq!(replay(Mutant::NativeCDropped), Err(divergence));
}

/// A package without a role fails the plan, and is named in both modes.
#[test]
fn unclassified_package_fails_the_plan() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[("fraktor-probe-kernel", "", "#![no_std]\n"), ("fraktor-probe-bench", "", "#![no_std]\n")]);
  let output = run_cli(root.path(), &["--plan"]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let named: Vec<_> = stderr.lines().filter(|line| line.ends_with(": unclassified")).collect();
  assert_eq!(
    named,
    ["fraktor-probe-bench --no-default-features: unclassified", "fraktor-probe-bench default: unclassified"],
    "{stderr}"
  );
}

const PORT: &str = "fraktor-probe-port";

/// Bundles and testkits follow their dependencies, not their names or feature names. A `std`
/// feature that brings in only layers, as in `fraktor-examples`, checks. An unconditional host
/// adaptor, as in `fraktor-stream`, excludes the default mode; the mode without default features
/// reaches the same host adaptor and is still checked, so checking it compiles that adaptor too. A
/// testkit that depends only on a port, as `fraktor-remote-testkit` does, checks in both
/// modes, and one that depends on a host adaptor is excluded in both.
#[test]
fn bundles_and_testkits_follow_their_dependencies() {
  let root = tempdir().unwrap();
  let std_layer = format!("{}[features]\ndefault = [\"std\"]\nstd = [\"dep:{PORT}\"]\n", optional(PORT));
  workspace(root.path(), &[
    ("fraktor-examples", &std_layer, "#![no_std]\n"),
    ("fraktor-stream", &dependency(HOST), "#![no_std]\n"),
    ("fraktor-remote-testkit", &dependency(PORT), "#![no_std]\n"),
    ("fraktor-testkit", &dependency(HOST), "#![no_std]\n"),
    (HOST, "", "\n"),
    (PORT, "", "#![no_std]\n"),
  ]);
  let plan = |color| {
    Command::new(cli())
      .args(["wasm32-check", "--plan"])
      .env("CARGO_TERM_COLOR", color)
      .current_dir(root.path())
      .output()
      .unwrap()
  };
  let output = plan("never");
  let colored = plan("always");
  assert_eq!(colored.status.code(), Some(0), "{}", String::from_utf8_lossy(&colored.stderr));
  assert_eq!(colored.stdout, output.stdout);
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert_eq!(output.status.code(), Some(0), "{}", String::from_utf8_lossy(&output.stderr));
  let shaped = ["fraktor-examples ", "fraktor-stream ", "fraktor-remote-testkit ", "fraktor-testkit "];
  let lines: Vec<_> = stdout.lines().filter(|line| shaped.iter().any(|name| line.starts_with(name))).collect();
  assert_eq!(lines, [
    "fraktor-examples --no-default-features: check",
    "fraktor-examples default: check",
    "fraktor-remote-testkit --no-default-features: check",
    "fraktor-remote-testkit default: check",
    "fraktor-stream --no-default-features: check",
    "fraktor-stream default: excluded host-bundle (reaches fraktor-host-adaptor-tokio)",
    "fraktor-testkit --no-default-features: excluded host-testkit (reaches fraktor-host-adaptor-tokio)",
    "fraktor-testkit default: excluded host-testkit (reaches fraktor-host-adaptor-tokio)",
  ]);
}

fn optional(name: &str) -> String {
  format!("[dependencies]\n{name} = {{ path = \"../{name}\", optional = true }}\n")
}

/// The committed stand-in for `cargo`, which records each call and runs the real one. Two packages
/// build this file, so the script is found from the repository root.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
#[cfg(unix)]
fn recorder() -> PathBuf {
  let script = "tools/xtask/xtask/tests/wasm32-check-stubs/cargo";
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .map(|root| root.join(script))
    .find(|script| script.is_file())
    .unwrap()
}

fn run_cli_with_cargo_log(root: &Path, args: &[&str]) -> (Output, Vec<String>) {
  let mut cmd = Command::new(cli());
  cmd.arg("wasm32-check").args(args).current_dir(root).env("CARGO_TARGET_DIR", root.join("target"));
  #[cfg(unix)]
  let log = {
    let log = root.join("cargo-calls.log");
    cmd.env("CARGO", recorder()).env("REAL_CARGO", env!("CARGO")).env("CARGO_CALL_LOG", &log);
    log
  };
  let output = cmd.output().unwrap();
  #[cfg(unix)]
  let calls = fs::read_to_string(log).unwrap_or_default().lines().map(String::from).collect();
  #[cfg(not(unix))]
  let calls = vec![];
  (output, calls)
}

fn has_wasm_rmeta_in(dir: &Path, exact: &str, prefix: &str) -> bool {
  for entry in fs::read_dir(dir).ok().into_iter().flatten().filter_map(Result::ok) {
    let path = entry.path();
    if path.is_dir() {
      if has_wasm_rmeta_in(&path, exact, prefix) {
        return true;
      }
    } else if entry
      .file_name()
      .to_str()
      .is_some_and(|name| name == exact || (name.starts_with(prefix) && name.ends_with(".rmeta")))
    {
      return true;
    }
  }
  false
}

fn has_wasm_rmeta(root: &Path, crate_stem: &str) -> bool {
  let debug = root.join("target/wasm32-unknown-unknown/debug");
  let exact = format!("lib{crate_stem}.rmeta");
  let prefix = format!("lib{crate_stem}-");
  has_wasm_rmeta_in(&debug, &exact, &prefix)
}

/// Running without `--plan` compiles every must-check pair for wasm32 and skips excluded ones
/// (including adaptors and bundles that transitively reach `zstd-sys`, #2013).
#[test]
fn compiles_checked_pairs_and_skips_excluded_ones() {
  let root = tempdir().unwrap();
  let zstd_adaptor = dependency(ZSTD_SYS);
  let stream_bundle = dependencies(&[HOST, "fraktor-stream-adaptor-zstd"]);
  workspace_with_external(
    root.path(),
    &[
      ("fraktor-probe-kernel", "", "#![no_std]\npub fn ok() -> u32 { 1 }\n"),
      ("fraktor-host-adaptor-std", "", "use std::os::unix::fs::MetadataExt;\npub fn host_only<T: MetadataExt>() {}\n"),
      (HOST, "", "use std::os::unix::fs::MetadataExt;\npub fn host_only<T: MetadataExt>() {}\n"),
      (
        "fraktor-stream-adaptor-zstd",
        &zstd_adaptor,
        "use std::os::unix::fs::MetadataExt;\npub fn native_only<T: MetadataExt>() {}\n",
      ),
      (
        "fraktor-stream",
        &stream_bundle,
        "use std::os::unix::fs::MetadataExt;\npub fn bundle_only<T: MetadataExt>() {}\n",
      ),
    ],
    &[(ZSTD_SYS, "", "#![no_std]\n")],
  );
  let (output, calls) = run_cli_with_cargo_log(root.path(), &[]);
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "{stderr}");
  let lines: Vec<_> = stdout.lines().collect();
  assert_eq!(lines, [
    "fraktor-host-adaptor-std --no-default-features: excluded host-adaptor",
    "fraktor-host-adaptor-std default: excluded host-adaptor",
    "fraktor-host-adaptor-tokio --no-default-features: excluded host-adaptor",
    "fraktor-host-adaptor-tokio default: excluded host-adaptor",
    "fraktor-probe-kernel --no-default-features: check",
    "fraktor-probe-kernel default: check",
    "fraktor-stream --no-default-features: excluded native-c (reaches fraktor-host-adaptor-tokio; zstd-sys, which compiles C libzstd via clang on wasm32 (#2013))",
    "fraktor-stream default: excluded host-bundle (reaches fraktor-host-adaptor-tokio; zstd-sys, which compiles C libzstd via clang on wasm32 (#2013))",
    "fraktor-stream-adaptor-zstd --no-default-features: excluded native-c (zstd-sys, which compiles C libzstd via clang on wasm32 (#2013))",
    "fraktor-stream-adaptor-zstd default: excluded native-c (zstd-sys, which compiles C libzstd via clang on wasm32 (#2013))",
  ]);
  #[cfg(unix)]
  {
    let checks: Vec<_> = calls.iter().filter(|line| line.starts_with("check ")).map(String::as_str).collect();
    assert_eq!(checks, [
      "check -j2 --locked -p fraktor-probe-kernel --target wasm32-unknown-unknown --no-default-features",
      "check -j2 --locked -p fraktor-probe-kernel --target wasm32-unknown-unknown",
    ]);
  }
  assert!(has_wasm_rmeta(root.path(), "fraktor_probe_kernel"), "expected wasm32 rmeta for fraktor-probe-kernel");
  assert!(
    !has_wasm_rmeta(root.path(), "fraktor_host_adaptor_std"),
    "excluded host adaptor must not compile for wasm32"
  );
  assert!(
    !has_wasm_rmeta(root.path(), "fraktor_stream_adaptor_zstd"),
    "excluded native-c adaptor must not compile for wasm32"
  );
  assert!(!has_wasm_rmeta(root.path(), "fraktor_stream"), "excluded native-c bundle must not compile for wasm32");
}

/// `-p <package>` checks only the selected packages and rejects unknown workspace names.
#[test]
fn package_flag_checks_only_selected_packages_and_rejects_unknown() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[
    ("fraktor-probe-kernel", "", "#![no_std]\npub fn ok() -> u32 { 1 }\n"),
    ("fraktor-probe-port", "", "use std::os::unix::fs::MetadataExt;\npub fn broken<T: MetadataExt>() {}\n"),
  ]);
  let (output, calls) = run_cli_with_cargo_log(root.path(), &["-p", "fraktor-probe-kernel"]);
  let stdout = String::from_utf8_lossy(&output.stdout);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "{stderr}");
  let lines: Vec<_> = stdout.lines().collect();
  assert_eq!(lines, ["fraktor-probe-kernel --no-default-features: check", "fraktor-probe-kernel default: check"]);
  #[cfg(unix)]
  {
    let checks: Vec<_> = calls.iter().filter(|line| line.starts_with("check ")).map(String::as_str).collect();
    assert_eq!(checks, [
      "check -j2 --locked -p fraktor-probe-kernel --target wasm32-unknown-unknown --no-default-features",
      "check -j2 --locked -p fraktor-probe-kernel --target wasm32-unknown-unknown",
    ]);
  }
  assert!(has_wasm_rmeta(root.path(), "fraktor_probe_kernel"));
  assert!(!has_wasm_rmeta(root.path(), "fraktor_probe_port"));

  let unknown = run_cli(root.path(), &["-p", "fraktor-missing-kernel"]);
  let unknown_stderr = String::from_utf8_lossy(&unknown.stderr);
  assert_eq!(unknown.status.code(), Some(1), "{unknown_stderr}");
  assert!(
    unknown_stderr.contains("wasm32-check: unknown workspace package fraktor-missing-kernel"),
    "{unknown_stderr}"
  );
}

/// Introducing a host-only `std` import into a must-check package fails the gate and names the
/// package.
#[test]
fn std_only_import_in_checked_package_fails_the_gate() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[
    ("fraktor-probe-kernel", "", "use std::os::unix::fs::MetadataExt;\npub fn broken<T: MetadataExt>() {}\n"),
    ("fraktor-probe-port", "", "#![no_std]\npub fn ok() -> u32 { 1 }\n"),
  ]);
  let output = run_cli(root.path(), &[]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(
    stderr.contains(
      "wasm32-check: fraktor-probe-kernel --no-default-features failed cargo check for wasm32-unknown-unknown"
    ),
    "{stderr}"
  );
}

/// An unclassified package fails `wasm32-check` without `--plan` too, naming the package.
#[test]
fn unclassified_package_fails_the_gate() {
  let root = tempdir().unwrap();
  workspace(root.path(), &[("fraktor-probe-kernel", "", "#![no_std]\n"), ("fraktor-probe-bench", "", "#![no_std]\n")]);
  let output = run_cli(root.path(), &[]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  let named: Vec<_> = stderr.lines().filter(|line| line.ends_with(": unclassified")).collect();
  assert_eq!(
    named,
    ["fraktor-probe-bench --no-default-features: unclassified", "fraktor-probe-bench default: unclassified"],
    "{stderr}"
  );
}
