// SPDX-License-Identifier: Apache-2.0
//! Build the unchanged CLI once against the model's base, independent of live lock reductions.
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

pub(super) fn binary() -> &'static Path {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  BINARY.get_or_init(build)
}

fn build() -> PathBuf {
  let tmp = Path::new(env!("CARGO_TARGET_TMPDIR"));
  let root = tmp.join(format!("base-{}", std::process::id()));
  let tool = root.join("tools/syn-check");
  let source = Path::new(env!("CARGO_MANIFEST_DIR"));
  fs::create_dir_all(&tool).unwrap();
  for file in ["Cargo.toml", "Cargo.lock", "build.rs"] {
    fs::copy(source.join(file), tool.join(file)).unwrap();
  }
  for dir in ["src", "judge", "cohesion-domain"] {
    copy_sources(&source.join(dir), &tool.join(dir));
  }
  let base = super::locked();
  fs::write(root.join(super::LOCK), format!("{} {} 6 #1084\n", base.dir, base.group)).unwrap();
  let dir = root.join(&base.dir);
  fs::create_dir_all(&dir).unwrap();
  for leaf in &base.leaves {
    fs::write(dir.join(leaf), "").unwrap();
  }
  let target = root.join("target");
  let output = Command::new(env!("CARGO"))
    .current_dir(tool)
    .env("CARGO_PROFILE_DEV_DEBUG", "0")
    .env("CARGO_INCREMENTAL", "0")
    .args(["build", "--frozen", "-j1", "--bin", "syn-check", "--target-dir"])
    .arg(&target)
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let suffix = std::env::consts::EXE_SUFFIX;
  let binary = tmp.join(format!("base-checker-{}{suffix}", std::process::id()));
  fs::rename(target.join("debug").join(format!("syn-check{suffix}")), &binary).unwrap();
  fs::remove_dir_all(root).unwrap();
  binary
}

fn copy_sources(source: &Path, dest: &Path) {
  fs::create_dir_all(dest).unwrap();
  for entry in fs::read_dir(source).unwrap() {
    let entry = entry.unwrap();
    let path = entry.path();
    let to = dest.join(entry.file_name());
    if path.is_dir() {
      if entry.file_name() != "target" && entry.file_name() != "tests" {
        copy_sources(&path, &to);
      }
    } else if path.extension().is_some_and(|ext| ext == "rs" || ext == "toml") {
      fs::copy(path, to).unwrap();
    }
  }
}
