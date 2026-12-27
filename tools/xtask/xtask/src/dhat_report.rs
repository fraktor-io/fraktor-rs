// SPDX-License-Identifier: Apache-2.0
//! `xtask dhat-report [--top <n>] [--frames <n>] <out-dir> <profile.json|dir>...`: ranks the
//! allocation call stacks of dhat heap profiles (#3213), such as those that `dhat_compare` of
//! `benchmarks/actor-compare` writes. A directory stands for its `dhat-heap*.json` files. It writes
//! `<out-dir>/summary.md` and `<out-dir>/results.json`, and prints the summary. A profile that
//! cannot be read fails the command before anything is written.

use std::{
  fs,
  num::NonZeroUsize,
  path::{Path, PathBuf},
};

use serde_json::{json, Value};

mod frame;
mod profile;

use profile::{Profile, Site};

const USAGE: &str = "usage: xtask dhat-report [--top <n>] [--frames <n>] <out-dir> <profile.json|dir>...";

const FOOTNOTE: &str = "\
- **Total**: allocated over the whole run, whether freed or not. A reallocation counts as an allocation.
- **At peak**: live at the moment when the heap of the whole process was largest.
- **At end**: still live when the profile ended.
- **Call stack**: innermost frame first, without the leading frames of the allocator and the standard collections. \
`results.json` has every recorded frame.
";

#[derive(Debug, PartialEq, Eq)]
struct Options {
  /// Call stacks in each ranking.
  top:     usize,
  /// Frames shown of each call stack in the summary.
  frames:  usize,
  out_dir: PathBuf,
  inputs:  Vec<PathBuf>,
}

fn parse(args: &[String]) -> Result<Options, String> {
  let (mut top, mut frames, mut paths) = (5, 6, Vec::new());
  let mut args = args.iter();
  while let Some(arg) = args.next() {
    let count = match arg.as_str() {
      | "--top" => &mut top,
      | "--frames" => &mut frames,
      | _ if arg.starts_with('-') => return Err(format!("dhat-report: unknown option {arg:?}\n{USAGE}")),
      | _ => {
        paths.push(PathBuf::from(arg));
        continue;
      },
    };
    let value = args.next().and_then(|value| value.parse::<NonZeroUsize>().ok());
    *count = value.ok_or_else(|| format!("dhat-report: {arg} needs a positive number\n{USAGE}"))?.get();
  }
  if paths.len() < 2 {
    return Err(USAGE.into());
  }
  let out_dir = paths.remove(0);
  Ok(Options { top, frames, out_dir, inputs: paths })
}

/// The profiles that `input` stands for, in the order of their names.
fn profile_paths(input: &Path) -> Result<Vec<PathBuf>, String> {
  if !input.is_dir() {
    return Ok(vec![input.into()]);
  }
  let failed = |error| format!("dhat-report: {}: {error}", input.display());
  let mut paths = Vec::new();
  for entry in fs::read_dir(input).map_err(failed)? {
    let path = entry.map_err(failed)?.path();
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    if name.starts_with("dhat-heap") && name.ends_with(".json") {
      paths.push(path);
    }
  }
  if paths.is_empty() {
    return Err(format!("dhat-report: {}: no dhat-heap*.json", input.display()));
  }
  paths.sort();
  Ok(paths)
}

fn read_profile(path: &Path) -> Result<Profile, String> {
  let failed = |reason: String| format!("dhat-report: {}: {reason}", path.display());
  let text = fs::read_to_string(path).map_err(|error| failed(error.to_string()))?;
  let stem = path.file_stem().unwrap_or_default().to_string_lossy();
  let name = stem.strip_prefix("dhat-heap-").unwrap_or(&stem);
  Profile::parse(name, &text).map_err(failed)
}

/// `part` in percent of `whole`; nothing is no share of nothing.
fn percent(part: u64, whole: u64) -> f64 {
  if whole == 0 {
    0.0
  } else {
    part as f64 / whole as f64 * 100.0
  }
}

/// The `top` sites with the largest nonzero `bytes`. Equal sites keep an order that does not depend
/// on the order in the file.
fn ranking(profile: &Profile, top: usize, bytes: fn(&Site) -> u64) -> Vec<&Site> {
  let mut sites: Vec<_> = profile.sites.iter().filter(|site| bytes(site) > 0).collect();
  sites.sort_by(|a, b| bytes(b).cmp(&bytes(a)).then(b.total.blocks.cmp(&a.total.blocks)).then(a.frames.cmp(&b.frames)));
  sites.truncate(top);
  sites
}

fn total_bytes(site: &Site) -> u64 {
  site.total.bytes
}

fn end_bytes(site: &Site) -> u64 {
  site.at_end.bytes
}

fn ranking_table(title: &str, profile: &Profile, options: &Options, bytes: fn(&Site) -> u64) -> String {
  let sites = ranking(profile, options.top, bytes);
  if sites.is_empty() {
    return format!("{title}: none.\n\n");
  }
  let whole = profile.sites.iter().map(bytes).sum();
  let mut text = format!(
    "{title}:\n\n| # | Share | Total bytes | Total blocks | Bytes at peak | Bytes at end | Call stack |\n| ---: | \
     ---: | ---: | ---: | ---: | ---: | --- |\n"
  );
  for (rank, site) in (1..).zip(sites) {
    let stack = frame::shown(&site.frames, options.frames).join("<br>");
    let share = percent(bytes(site), whole);
    let Site { total, at_peak, at_end, .. } = site;
    text.push_str(&format!(
      "| {rank} | {share:.1}% | {} | {} | {} | {} | {stack} |\n",
      total.bytes, total.blocks, at_peak.bytes, at_end.bytes
    ));
  }
  text.push('\n');
  text
}

fn summary(profiles: &[Profile], options: &Options) -> String {
  let mut text = String::from(
    "## Heap allocation call stacks\n\n| Profile | Total bytes | Total blocks | Bytes at peak | Bytes at end | Blocks \
     at end |\n| --- | ---: | ---: | ---: | ---: | ---: |\n",
  );
  for profile in profiles {
    let (total, peak, end) =
      (profile.sum(|site| site.total), profile.sum(|site| site.at_peak), profile.sum(|s| s.at_end));
    text.push_str(&format!(
      "| `{}` | {} | {} | {} | {} | {} |\n",
      profile.name, total.bytes, total.blocks, peak.bytes, end.bytes, end.blocks
    ));
  }
  text.push('\n');
  for profile in profiles {
    text.push_str(&format!("### `{}`\n\n", profile.name));
    text.push_str(&ranking_table("Most bytes allocated", profile, options, total_bytes));
    text.push_str(&ranking_table("Most bytes left at the end", profile, options, end_bytes));
  }
  text.push_str(FOOTNOTE);
  text
}

fn site_json(site: &Site, share: f64) -> Value {
  json!({
    "share_pct": share,
    "total_bytes": site.total.bytes,
    "total_blocks": site.total.blocks,
    "own_peak_bytes": site.own_peak.bytes,
    "own_peak_blocks": site.own_peak.blocks,
    "peak_bytes": site.at_peak.bytes,
    "peak_blocks": site.at_peak.blocks,
    "end_bytes": site.at_end.bytes,
    "end_blocks": site.at_end.blocks,
    "frames": site.frames,
  })
}

fn profile_json(profile: &Profile, top: usize) -> Value {
  let (total, peak, end) =
    (profile.sum(|site| site.total), profile.sum(|site| site.at_peak), profile.sum(|s| s.at_end));
  let ranked = |bytes: fn(&Site) -> u64, whole| -> Vec<_> {
    ranking(profile, top, bytes).into_iter().map(|site| site_json(site, percent(bytes(site), whole))).collect()
  };
  json!({
    "profile": profile.name,
    "total_bytes": total.bytes,
    "total_blocks": total.blocks,
    "peak_bytes": peak.bytes,
    "peak_blocks": peak.blocks,
    "end_bytes": end.bytes,
    "end_blocks": end.blocks,
    "call_stacks": profile.sites.len(),
    "top_by_total_bytes": ranked(total_bytes, total.bytes),
    "top_by_end_bytes": ranked(end_bytes, end.bytes),
  })
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  let options = parse(args)?;
  let mut profiles = Vec::new();
  for input in &options.inputs {
    for path in profile_paths(input)? {
      profiles.push(read_profile(&path)?);
    }
  }
  let summary = summary(&profiles, &options);
  let results: Vec<_> = profiles.iter().map(|profile| profile_json(profile, options.top)).collect();
  let mut results = format!("{:#}", json!({ "profiles": results }));
  results.push('\n');
  let write = |name: &str, text: &str| {
    let path = options.out_dir.join(name);
    fs::write(&path, text).map_err(|error| format!("dhat-report: {}: {error}", path.display()))
  };
  fs::create_dir_all(&options.out_dir)
    .map_err(|error| format!("dhat-report: {}: {error}", options.out_dir.display()))?;
  write("summary.md", &summary)?;
  write("results.json", &results)?;
  print!("{summary}");
  Ok(())
}

#[cfg(test)]
#[path = "dhat_report_test.rs"]
mod tests;
