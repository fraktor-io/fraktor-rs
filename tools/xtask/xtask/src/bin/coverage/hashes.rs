// SPDX-License-Identifier: Apache-2.0
//! Compare LLVM coverage mapping v3+ records with the indexed profile on Linux x86-64.
use super::{checked, Path, Result};
use md5::{Digest, Md5};
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::Write,
  process::Command,
};

pub(super) fn compare(dir: &Path, object: &Path, index: &Path) -> Result<()> {
  let section = index.with_extension("covfun");
  checked(
    Command::new("llvm-objcopy")
      .args(["--only-section=__llvm_covfun", "--output-target=binary"])
      .arg(object)
      .arg(&section),
  )?;
  let info = checked(Command::new("llvm-profdata").args(["show", "--all-functions", "--counts"]).arg(index))?;
  let mut names = BTreeMap::new();
  let mut symbol = "";
  for line in info.lines() {
    if line.starts_with("  ") && !line.starts_with("   ") && line.ends_with(':') {
      symbol = line.trim_end_matches(':').trim();
    } else if let Some(hash) = line.trim().strip_prefix("Hash: 0x") {
      // The LLVM format uses the low 64 bits of MD5 for the name reference.
      let key: [u8; 8] = Md5::digest(symbol.as_bytes())[..8].try_into()?;
      let (_, hashes) = names.entry(key).or_insert_with(|| (symbol, BTreeSet::new()));
      hashes.insert(u64::from_str_radix(hash, 16)?);
    }
  }
  let bytes = fs::read(&section)?;
  let mut offset = 0;
  let mut log = fs::File::create(dir.join("rejected-hashes.txt"))?;
  while offset < bytes.len() {
    let header = bytes.get(offset..offset + 28).ok_or("short coverage record")?;
    let key: [u8; 8] = header[..8].try_into()?;
    let size = u32::from_le_bytes(header[8..12].try_into()?) as usize;
    let requested = u64::from_le_bytes(header[12..20].try_into()?);
    if let Some((name, available)) = names.get(&key) {
      if !available.contains(&requested) {
        writeln!(log, "{name} requested={requested:#x} indexed={available:x?}")?;
      }
    }
    offset = (offset + 28 + size).next_multiple_of(8);
  }
  Ok(())
}
