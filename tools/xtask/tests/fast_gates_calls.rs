// SPDX-License-Identifier: Apache-2.0
//! The fast gates run the MBT gate in its default mode and in `--io-adaptor` mode, so CI keeps
//! every io-adaptor rule while the default mode checks every layer (#1225).

const SCRIPT: &str = include_str!("../../../scripts/check_fast_gates.sh");
const EVERY_LAYER: &str = "uv run python3 scripts/check_mbt_gate.py";
const IO_ADAPTOR: &str = "uv run python3 scripts/check_mbt_gate.py --io-adaptor";

/// The commands of the non-comment lines that run `scripts/check_mbt_gate.py`, without the
/// `queue_task "<gate>" "<label>"` prefix.
fn mbt_gate_commands(script: &str) -> Vec<String> {
  script
    .lines()
    .map(str::trim)
    .filter(|line| !line.starts_with('#') && line.contains("scripts/check_mbt_gate.py"))
    .map(|line| {
      let command = line.strip_prefix("queue_task ").unwrap_or(line);
      let command = command.splitn(3, "\" ").nth(2).unwrap_or(command);
      command.to_string()
    })
    .collect()
}

#[test]
fn the_fast_gates_run_both_mbt_gate_modes() {
  assert_eq!(mbt_gate_commands(SCRIPT), [EVERY_LAYER, IO_ADAPTOR]);
}

#[test]
fn removing_either_mode_breaks_the_pin() {
  for (removed, remaining) in [(EVERY_LAYER, IO_ADAPTOR), (IO_ADAPTOR, EVERY_LAYER)] {
    let script: String =
      SCRIPT.lines().filter(|line| !line.trim_end().ends_with(removed)).map(|line| format!("{line}\n")).collect();
    assert_eq!(mbt_gate_commands(&script), [remaining], "removing `{removed}`");
  }
}
