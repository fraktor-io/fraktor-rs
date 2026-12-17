// SPDX-License-Identifier: Apache-2.0
use pr_signal_yaml::validate;
use std::{error::Error, fs, process::ExitCode};

fn main() -> Result<ExitCode, Box<dyn Error>> {
  let mut status = ExitCode::SUCCESS;
  for entry in fs::read_dir(".github/workflows")? {
    let path = entry?.path();
    if !matches!(path.extension().and_then(|ext| ext.to_str()), Some("yml" | "yaml")) {
      continue;
    }
    let stem = path.file_stem().and_then(|s| s.to_str()).ok_or("invalid workflow name")?;
    if let Err(error) = validate(stem, &fs::read(&path)?) {
      eprintln!("{}: {error}", path.display());
      status = ExitCode::FAILURE;
    }
  }
  Ok(status)
}
