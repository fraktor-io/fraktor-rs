// SPDX-License-Identifier: Apache-2.0
use std::{env, fs, io::Write, path::Path, process, thread, time::Duration};
fn main() {
  let args: Vec<_> = env::args().skip(1).collect();
  assert_eq!(args[0], "api");
  if args[1] == "graphql" && args.iter().any(|s| s.contains("checkSuites(first:100,after:$cursor")) {
    let cursor = args.iter().find_map(|a| a.strip_prefix("cursor=")).unwrap();
    let response = fs::read_to_string(format!("suite-page-{cursor}")).expect("unexpected suite page");
    if let Some(message) = response.strip_prefix("stderr:") {
      eprintln!("{message}");
      process::exit(1);
    }
    if response == "fail" {
      process::exit(1);
    }
    println!("{response}");
    return;
  }
  if args[1] == "graphql" && args.iter().any(|s| s.contains("runs:checkRuns(first:100,after:$cursor")) {
    let id = args.iter().find_map(|a| a.strip_prefix("id=")).unwrap();
    let cursor = args.iter().find_map(|a| a.strip_prefix("cursor=")).unwrap();
    let response = fs::read_to_string(format!("checks-page-{id}-{cursor}")).expect("unexpected check runs page");
    if let Some(message) = response.strip_prefix("stderr:") {
      eprintln!("{message}");
      process::exit(1);
    }
    if response == "fail" {
      process::exit(1);
    }
    println!("{response}");
    return;
  }
  if args[1] == "graphql" && args.iter().any(|s| s.contains("runs:checkRuns(first:100")) {
    checks(&args);
    return;
  }
  if args[1].contains("/commits/") {
    let sha = args[1].split('/').nth(4).unwrap();
    let page = args[1].split_once("&page=").unwrap().1;
    let statuses = fs::read_to_string(format!("prior{page}")).unwrap_or_else(|_| "[]".into());
    if statuses == "fail" {
      process::exit(1);
    }
    println!("{{\"sha\":\"{sha}\",\"statuses\":{statuses}}}");
    return;
  }
  let kind = if args.iter().any(|s| s.contains("/statuses/")) {
    "post"
  } else if args[1] == "graphql" {
    "graph"
  } else {
    assert!(args.iter().any(|s| s.contains("/pulls?base=main&state=open&per_page=100")));
    "list"
  };
  let page = args.iter().find_map(|s| s.split_once("&page=").map(|(_, v)| v.parse::<usize>().unwrap())).unwrap_or(1);
  let count = fs::read_to_string(kind).unwrap_or_default().lines().count();
  if kind == "list" && page > 1 {
    let key = format!("list{}", count - 1);
    let base = if Path::new(&key).exists() { key } else { "list-default".into() };
    println!("{}", fs::read_to_string(format!("{base}-page{page}")).unwrap());
    return;
  }
  writeln!(
    fs::OpenOptions::new().append(true).create(true).open(kind).unwrap(),
    "{}",
    args.join(" ").replace('\n', " ")
  )
  .unwrap();
  // A test holds every request of the kind that `hold` names until it renames another file over it.
  while fs::read_to_string("hold").is_ok_and(|held| held == kind) {
    thread::sleep(Duration::from_millis(5));
  }
  if let Ok(ms) = fs::read_to_string(format!("slow-{kind}{count}")) {
    thread::sleep(Duration::from_millis(ms.trim().parse().unwrap()));
  }
  let response = fs::read_to_string(format!("{kind}{count}"))
    .or_else(|_| fs::read_to_string(format!("{kind}-default")))
    .expect("unexpected request");
  // Model a server committing a queued write after the client was killed and a later write
  // arrived. The commit happens at the next listing.
  if kind == "list" && Path::new("queued").exists() && Path::new("corrected").exists() {
    let pending = fs::read_to_string("queued").unwrap();
    writeln!(fs::OpenOptions::new().append(true).create(true).open("accepted").unwrap(), "{pending}").unwrap();
    fs::remove_file("queued").unwrap();
    fs::remove_file("corrected").unwrap();
  }
  if kind == "post" && response == "late" {
    fs::write("queued", args.join(" ")).unwrap();
    loop {
      thread::park();
    }
  }
  if let Some(message) = response.strip_prefix("stderr:") {
    eprintln!("{message}");
    process::exit(1);
  }
  let mut parts = response.split(':');
  let http = (parts.next() == Some("http")).then(|| parts.next().unwrap().parse::<u16>().unwrap());
  if let Some(code) = http {
    if args.iter().any(|a| a == "--include") {
      print!("HTTP/2.0 {code} Response\r\nContent-Type: application/json\r\n");
      if let Some(delay) = parts.next() {
        print!("Retry-After: {delay}\r\n");
      }
      print!("\r\n");
    }
    if !(200..300).contains(&code) {
      if parts.next() == Some("secondary") {
        println!("{{\"message\":\"You have exceeded a secondary rate limit.\"}}");
      } else {
        println!("{{}}");
      }
      process::exit(i32::from(code >= 400));
    }
  }
  if kind == "post" && Path::new("queued").exists() {
    fs::write("corrected", "").unwrap();
  }
  if kind == "post" && response != "fail" {
    // Mutate the accepted wire state independently of the client acknowledgement.
    let mut accepted = args.clone();
    if let Ok(replacement) = fs::read_to_string(format!("mutate{count}")) {
      let field = accepted.iter_mut().find(|s| s.starts_with("state=")).unwrap();
      *field = format!("state={replacement}");
    }
    writeln!(fs::OpenOptions::new().append(true).create(true).open("accepted").unwrap(), "{}", accepted.join(" "))
      .unwrap();
  }
  if response == "delay" {
    loop {
      thread::park();
    }
  }
  if response == "lost" {
    process::exit(1)
  }
  if response == "fail" {
    process::exit(1)
  }
  if kind == "post" && (response == "{}" || http.is_some()) {
    if http.is_none() && args.iter().any(|a| a == "--include") {
      print!("HTTP/2.0 201 Created\nContent-Type: application/json\n\n");
    }
    let field = |key: &str| args.iter().find_map(|a| a.strip_prefix(key)).unwrap();
    println!(
      "{{\"state\":{:?},\"context\":{:?},\"description\":{:?}}}",
      field("state="),
      field("context="),
      field("description=")
    );
    return;
  }
  if kind == "list" {
    let key = format!("list{count}");
    let base = if Path::new(&key).exists() { key } else { "list-default".into() };
    println!("{}", fs::read_to_string(format!("{base}-page1")).unwrap());
    return;
  }
  println!("{response}");
}

// Answers the check-run read of fresh suites. A line `S<id> <JSON array>` of the file `checks` gives
// the latest check runs of that suite; a suite without a line has none.
fn checks(args: &[String]) {
  writeln!(fs::OpenOptions::new().append(true).create(true).open("suites").unwrap(), "{}", args.join(" ")).unwrap();
  if Path::new("suites-fail").exists() {
    eprintln!("HTTP 502");
    process::exit(1);
  }
  let checks = fs::read_to_string("checks").unwrap_or_default();
  let nodes = args
    .iter()
    .filter_map(|a| a.strip_prefix("ids[]="))
    .map(|id| {
      if let Ok(raw) = fs::read_to_string(format!("checks-node-{id}")) {
        return raw;
      }
      let runs = checks.lines().find_map(|l| l.strip_prefix(&format!("{id} "))).unwrap_or("[]");
      format!(
        "{{\"databaseId\":{},\"runs\":{{\"totalCount\":{},\"pageInfo\":{{\"hasNextPage\":false}},\"nodes\":{runs}}}}}",
        &id[1..],
        runs.matches("\"name\"").count()
      )
    })
    .collect::<Vec<_>>();
  if let Ok(errors) = fs::read_to_string("checks-errors") {
    println!("{{\"data\":{{\"nodes\":[{}]}},\"errors\":{errors}}}", nodes.join(","));
    process::exit(1);
  }
  println!("{{\"data\":{{\"nodes\":[{}]}}}}", nodes.join(","));
}
