// SPDX-License-Identifier: Apache-2.0
use super::*;

fn boundary_spec(invariant_lines: &str) -> QuintText {
  let source = format!(
    "\
// spec-kind: boundary
module door_rules {{
  type Contract = int
  pure def contractHolds(c: Contract, quiet: bool): bool = c >= 0 and not(quiet)
}}
module door_contract {{
  import door_rules.*
  var c: Contract
  action init = c' = 0
  action step = c' = c
{invariant_lines}
}}
"
  );
  QuintText::parse(&source)
}

fn registered() -> Registered {
  Registered { main: "door_contract".into(), invariant: "invariant".into() }
}

#[test]
fn is_contract_holds_call_accepts_balanced_single_call_and_rejects_disjunctions() {
  assert!(is_contract_holds_call("contractHolds(c)"));
  assert!(is_contract_holds_call("contractHolds(c, not(false))"));
  assert!(is_contract_holds_call("contractHolds(c, \")\")"));
  assert!(!is_contract_holds_call("contractHolds(c) or not(false)"));
  assert!(!is_contract_holds_call("contractHolds(c, false) or true"));
  assert!(!is_contract_holds_call("contractHolds(c) implies not(false)"));
  assert!(!is_contract_holds_call("contractHolds(c) iff not(false)"));
  assert!(!is_contract_holds_call("contractHolds(c"));
  assert!(!is_contract_holds_call("not(contractHolds(c))"));
}

#[test]
fn checks_its_contract_rejects_boolean_disjunctions_for_direct_and_named_predicates() {
  let reg = registered();

  // Accepted forms.
  let direct = boundary_spec("  val invariant = contractHolds(c, not(false))");
  assert!(direct.checks_its_contract(Some(&reg)).is_ok());

  let named =
    boundary_spec("  val contractKept = contractHolds(c, not(false))\n  val invariant = and { contractKept, true }");
  assert!(named.checks_its_contract(Some(&reg)).is_ok());

  // Negative controls: direct disjunction / implication.
  for bad in [
    "  val invariant = contractHolds(c, false) or not(false)",
    "  val invariant = contractHolds(c, false) implies not(false)",
    "  val invariant = contractHolds(c, false) iff not(false)",
    "  val invariant = and { contractHolds(c, false) or not(false), true }",
    "  val contractKept = contractHolds(c, false) or not(false)\n  val invariant = and { contractKept, true }",
    "  val contractKept = contractHolds(c, false) implies not(false)\n  val invariant = contractKept",
  ] {
    let spec = boundary_spec(bad);
    assert!(spec.checks_its_contract(Some(&reg)).is_err(), "expected checks_its_contract to reject:\n{bad}");
  }
}
