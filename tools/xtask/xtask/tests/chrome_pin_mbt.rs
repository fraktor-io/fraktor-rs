// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use chrome_pin_domain::{binary_verified, pinned, pinned_binary, platform, verified, Arch, Os, Platform};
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
  /// The extracted binary differs from the pinned one in one byte, as it would if the zip or the
  /// binary changed after the zip was verified.
  BinarySwapped,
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

fn names(build: Platform) -> (&'static str, &'static str) {
  match build {
    | Platform::Linux64 => ("chrome-linux64.zip", "chrome-linux64/chrome"),
    | Platform::LinuxArm64 => ("chrome-linux-arm64.zip", "chrome-linux-arm64/chrome"),
    | Platform::MacArm64 => (
      "chrome-mac-arm64.zip",
      "chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
    ),
    | Platform::MacX64 => {
      ("chrome-mac-x64.zip", "chrome-mac-x64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing")
    },
  }
}

fn crc32(data: &[u8]) -> u32 {
  let mut crc = !0u32;
  for byte in data {
    crc ^= u32::from(*byte);
    for _ in 0..8 {
      crc = if crc & 1 == 1 { (crc >> 1) ^ 0xedb8_8320 } else { crc >> 1 };
    }
  }
  !crc
}

/// A zip archive that `unzip` extracts, with one stored file at `path`, so a refused install that
/// extracted anything would leave it behind.
fn archive(path: &str, content: &[u8]) -> Vec<u8> {
  let (name, crc, size) = (path.as_bytes(), crc32(content), content.len() as u32);
  let mut zip = Vec::new();
  zip.extend(0x0403_4b50u32.to_le_bytes());
  zip.extend([20, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  zip.extend(crc.to_le_bytes());
  zip.extend(size.to_le_bytes());
  zip.extend(size.to_le_bytes());
  zip.extend((name.len() as u16).to_le_bytes());
  zip.extend([0, 0]);
  zip.extend(name);
  zip.extend(content);
  let central = zip.len() as u32;
  zip.extend(0x0201_4b50u32.to_le_bytes());
  zip.extend([20, 3, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  zip.extend(crc.to_le_bytes());
  zip.extend(size.to_le_bytes());
  zip.extend(size.to_le_bytes());
  zip.extend((name.len() as u16).to_le_bytes());
  zip.extend([0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xa4, 0x81, 0, 0, 0, 0]);
  zip.extend(name);
  let size_of_central = zip.len() as u32 - central;
  zip.extend(0x0605_4b50u32.to_le_bytes());
  zip.extend([0, 0, 0, 0, 1, 0, 1, 0]);
  zip.extend(size_of_central.to_le_bytes());
  zip.extend(central.to_le_bytes());
  zip.extend([0, 0]);
  zip
}

/// Runs `wasm chrome` on a directory that already holds a real zip archive which is not the pinned
/// build, and returns `digest-mismatch` when the CLI refused it for its SHA-256, removed it, and
/// extracted nothing, so the directory is left empty.
fn install_through_cli(build: Platform) -> String {
  let root = tempdir().unwrap();
  let (zip, binary) = names(build);
  fs::write(root.path().join(zip), archive(binary, b"not the pinned build")).unwrap();
  let output = Command::new(cli()).args(["wasm", "chrome"]).arg(root.path()).output().unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  let left: Vec<_> = fs::read_dir(root.path()).unwrap().map(|e| e.unwrap().file_name()).collect();
  match (output.status.code(), stderr.trim().ends_with("is not the pinned one, so it was removed"), left.is_empty()) {
    | (Some(1), true, true) => "digest-mismatch".to_string(),
    | (code, _, _) => format!("exit {code:?} leaving {left:?}: {}", stderr.trim()),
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
    let mut extracted = pinned_binary(build);
    if text("binary") != "pinned" || mutant == Mutant::BinarySwapped {
      extracted[31] ^= 1;
    }
    let domain = match (verified(build, &digest), binary_verified(build, &extracted)) {
      | (false, _) => "digest-mismatch",
      | (true, false) => "binary-mismatch",
      | (true, true) => "installed",
    };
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

#[test]
fn binary_swapped_diverges() {
  let divergence = Divergence {
    step:     0,
    action:   "init",
    field:    "domain",
    expected: "installed".to_string(),
    actual:   "binary-mismatch".to_string(),
  };
  assert_eq!(replay(Mutant::BinarySwapped), Err(divergence));
}
