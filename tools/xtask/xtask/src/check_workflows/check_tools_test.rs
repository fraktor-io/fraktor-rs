// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::{check_tools_receipt, receipt_mismatch};

fn record(run: u64, attempt: u32) -> Value {
  json!({"run": run, "attempt": attempt, "lane": "tools", "status": "pass"})
}

fn needs(receipt: &Value) -> Value {
  json!({
    "pr-ci-jobs": {"outputs": {"run-check-tools": "true"}},
    "check-tools": {"result": "success", "outputs": {"receipt": receipt.to_string()}}
  })
}

#[test]
fn receipt_from_an_earlier_attempt_is_rejected_and_asks_for_a_full_rerun() {
  let error = check_tools_receipt(&needs(&record(321, 1)), record(321, 2)).unwrap_err().to_string();
  assert_eq!(
    error,
    "incorrect producer or failed tools receipt: it was recorded in attempt 1 of this run, not attempt 2; rerun all \
     jobs with `gh run rerun 321`, because `--failed` does not renew the receipts of the jobs that passed"
  );
}

#[test]
fn receipt_from_this_attempt_is_accepted() {
  assert!(check_tools_receipt(&needs(&record(321, 2)), record(321, 2)).is_ok());
}

#[test]
fn other_mismatches_do_not_suggest_a_rerun() {
  let mut failed = record(321, 1);
  failed["status"] = json!("fail");
  for wrong in [record(322, 1), record(322, 2), failed] {
    assert_eq!(
      receipt_mismatch("lints", &wrong, &record(321, 2)),
      "incorrect producer or failed lints receipt",
      "{wrong}"
    );
  }
}
