// SPDX-License-Identifier: Apache-2.0
use super::outcomes;

fn missing() -> Result<u16, String> {
  Err("no result".to_owned())
}

#[test]
fn each_request_gets_its_own_status() {
  let report = "FRAKTOR_STATUS 0 200 0 \nFRAKTOR_STATUS 1 404 0 \nFRAKTOR_STATUS 2 000 52 Empty reply from server\n\
                FRAKTOR_STATUS 3 200 18 end of response with 97 bytes missing\nFRAKTOR_STATUS 4 200 0 \n";
  assert_eq!(outcomes(report, 5, "no result"), [
    Ok(200),
    Ok(404),
    Err("curl: (52) Empty reply from server".to_owned()),
    Err("curl: (18) end of response with 97 bytes missing".to_owned()),
    Ok(200)
  ]);
}

/// A line that is not there, not whole, or of another request moves no status to another request.
#[test]
fn no_status_counts_behind_a_gap() {
  let first = "FRAKTOR_STATUS 0 200 0 \n";
  for rest in [
    "",
    "FRAKTOR_STATUS 1 200 0 ",
    "FRAKTOR_STATUS 1 200\nFRAKTOR_STATUS 2 200 0 \n",
    "FRAKTOR_STATUS 2 200 0 \n",
    "FRAKTOR_STATUS 0 200 0 \nFRAKTOR_STATUS 2 200 0 \n",
    "FRAKTOR_STATUS 1 OK 0 \nFRAKTOR_STATUS 2 200 0 \n",
    "FRAKTOR_STATUS 1 200  \nFRAKTOR_STATUS 2 200 0 \n",
    "200\nFRAKTOR_STATUS 2 200 0 \n",
    "\nFRAKTOR_STATUS 1 200 0 \nFRAKTOR_STATUS 2 200 0 \n",
  ] {
    assert_eq!(outcomes(&format!("{first}{rest}"), 3, "no result"), [Ok(200), missing(), missing()], "{rest:?}");
  }
  assert_eq!(outcomes("", 2, "no result"), [missing(), missing()]);
}

#[test]
fn a_line_more_than_the_requests_is_not_counted() {
  assert_eq!(outcomes("FRAKTOR_STATUS 0 404 0 \nFRAKTOR_STATUS 1 200 0 \n", 1, "no result"), [Ok(404)]);
}
