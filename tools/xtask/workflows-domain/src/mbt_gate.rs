// SPDX-License-Identifier: Apache-2.0
//! Whether `scripts/check_fast_gates.sh` runs the MBT gate in both of its modes, every layer and
//! `--io-adaptor`, under both interpreter branches (#1225). Modelled in
//! `tools/xtask/specs/mbt_gate_layers.qnt`.

/// The interpreter of one MBT gate call: `uv run python3`, or the `python3` fallback without `uv`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Interpreter {
  Uv,
  Python3,
}

/// The layers one MBT gate call checks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Layers {
  /// No flag: every layer.
  Every,
  /// `--io-adaptor`: the io-adaptor layer only.
  IoAdaptor,
  /// `--trace-rules`: the trace rules only.
  TraceRules,
  /// Any other text in the call.
  Other,
}

/// One line of the fast gates that names `scripts/check_mbt_gate.py`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GateCall {
  pub interpreter: Interpreter,
  pub layers:      Layers,
}

/// Whether `call` runs under `interpreter` and checks `layers`, which is `Every` or `IoAdaptor`.
fn is_call(call: GateCall, interpreter: Interpreter, layers: Layers) -> bool {
  let same_interpreter = matches!(
    (call.interpreter, interpreter),
    (Interpreter::Uv, Interpreter::Uv) | (Interpreter::Python3, Interpreter::Python3)
  );
  same_interpreter
    && matches!((call.layers, layers), (Layers::Every, Layers::Every) | (Layers::IoAdaptor, Layers::IoAdaptor))
}

/// The fast gates call the gate exactly four times: under `uv`, every layer and then
/// `--io-adaptor`, and the same two under the `python3` fallback. Proved in
/// `tools/lean/tooling/WorkflowsPolicy.lean`.
pub fn runs_both_modes(calls: &[GateCall]) -> bool {
  if calls.len() != 4 {
    return false;
  }
  is_call(calls[0], Interpreter::Uv, Layers::Every)
    && is_call(calls[1], Interpreter::Uv, Layers::IoAdaptor)
    && is_call(calls[2], Interpreter::Python3, Layers::Every)
    && is_call(calls[3], Interpreter::Python3, Layers::IoAdaptor)
}
