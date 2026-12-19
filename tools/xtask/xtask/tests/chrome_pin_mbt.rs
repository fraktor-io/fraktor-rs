// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use chrome_pin_domain::{pinned, platform, verified, Arch, Os, Platform};
use serde_json::Value;
use tempfile::tempdir;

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

/// A change to the download the replay checks, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The download's SHA-256 differs from the pinned digest in one byte, as a zip one character off
  /// would.
  OneCharDigest,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn os(name: &str) -> Os {
  match name {
    | "linux" => Os::Linux,
    | "macos" => Os::Macos,
    | _ => Os::Other,
  }
}

fn arch(name: &str) -> Arch {
  match name {
    | "x86_64" => Arch::X86_64,
    | "aarch64" => Arch::Aarch64,
    | _ => Arch::Other,
  }
}

fn zip_name(build: Platform) -> &'static str {
  match build {
    | Platform::Linux64 => "chrome-linux64.zip",
    | Platform::LinuxArm64 => "chrome-linux-arm64.zip",
    | Platform::MacArm64 => "chrome-mac-arm64.zip",
    | Platform::MacX64 => "chrome-mac-x64.zip",
  }
}

/// Runs `wasm chrome` on a directory that already holds a zip which is not the pinned build, and
/// returns `digest-mismatch` when the CLI refused it for its SHA-256 and extracted nothing.
fn install_through_cli(build: Platform) -> String {
  let root = tempdir().unwrap();
  fs::write(root.path().join(zip_name(build)), b"not the pinned build").unwrap();
  let output = Command::new(cli()).args(["wasm", "chrome"]).arg(root.path()).output().unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  let entries = fs::read_dir(root.path()).unwrap().count();
  match (output.status.code(), stderr.trim().ends_with("is not the pinned one"), entries) {
    | (Some(1), true, 1) => "digest-mismatch".to_string(),
    | (code, _, _) => format!("exit {code:?} with {entries} entries: {}", stderr.trim()),
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/chrome_pin.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 15);
  let here = platform(os(std::env::consts::OS), arch(std::env::consts::ARCH));
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["installed"].as_str().unwrap();
    let text = |key: &str| state["fetched"][key].as_str().unwrap();
    let Some(build) = platform(os(text("os")), arch(text("arch"))) else {
      if expected != "unsupported" {
        return Err(Divergence {
          step,
          action,
          field: "domain",
          expected: expected.into(),
          actual: "unsupported".into(),
        });
      }
      continue;
    };
    let mut digest = pinned(build);
    if text("digest") != "pinned" || mutant == Mutant::OneCharDigest {
      digest[0] ^= 1;
    }
    let domain = if verified(build, &digest) { "installed" } else { "digest-mismatch" };
    if domain != expected {
      return Err(Divergence { step, action, field: "domain", expected: expected.into(), actual: domain.into() });
    }
    if here == Some(build) && text("digest") != "pinned" {
      let actual = install_through_cli(build);
      if actual != expected {
        return Err(Divergence { step, action, field: "result", expected: expected.into(), actual });
      }
    }
  }
  Ok(())
}

#[test]
fn replays_chrome_pin_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn one_char_digest_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "domain",
    expected: "installed".to_string(),
    actual:   "digest-mismatch".to_string(),
  };
  assert_eq!(replay(Mutant::OneCharDigest), Err(divergence));
}
