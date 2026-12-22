// SPDX-License-Identifier: Apache-2.0
//! Scans `.github/workflows/*.{yml,yaml}` and `Makefile.toml` for remaining Python invocations
//! and emits `syn-check`-style `warning[workflow-python-debt]` diagnostics (#2164).

use std::{
  collections::BTreeSet,
  env,
  error::Error,
  fs,
  io::{self, Write},
  path::{Path, PathBuf},
};

use super::Check;

const MAX_SNIPPET_CHARS: usize = 96;

/// One Python invocation discovered in a workflow file or `Makefile.toml`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct PythonDebtFinding {
  pub(super) path:    String,
  pub(super) line:    usize,
  pub(super) snippet: String,
}

pub(super) fn report(root: &Path) -> Check {
  let findings = scan_repo(root)?;
  let github_actions = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
  emit_report(&findings, github_actions, &mut io::stdout(), &mut io::stderr())?;
  Ok(())
}

pub(super) fn emit_report(
  findings: &[PythonDebtFinding],
  github_actions: bool,
  out: &mut dyn Write,
  err: &mut dyn Write,
) -> io::Result<()> {
  if findings.is_empty() {
    writeln!(err, "warnings by rule: none")?;
    return Ok(());
  }
  let files_with_debt = findings.iter().map(|finding| finding.path.as_str()).collect::<BTreeSet<_>>().len();
  let count = findings.len();
  for finding in findings {
    writeln!(
      err,
      "warning[workflow-python-debt]: {}:{}: invokes Python ({}); migrate to makers + xtask + formal verification and \
       delete the Python script (#2164)",
      finding.path, finding.line, finding.snippet
    )?;
  }
  writeln!(err, "warnings by rule: workflow-python-debt={count}")?;
  writeln!(err, "{files_with_debt} workflow/makefile file(s), 0 violations, {count} workflow-python-debt warning(s)")?;
  if github_actions {
    writeln!(
      out,
      "::warning title=Workflow Python debt (#2164)::{count} Python invocation(s) remain across {files_with_debt} \
       workflow/Makefile file(s). Port them to makers + xtask + formal verification and delete the Python scripts."
    )?;
  }
  Ok(())
}

pub(super) fn scan_repo(root: &Path) -> Result<Vec<PythonDebtFinding>, Box<dyn Error>> {
  let mut findings = Vec::new();
  let workflows_dir = root.join(".github/workflows");
  if workflows_dir.is_dir() {
    let mut workflow_paths: Vec<PathBuf> = fs::read_dir(&workflows_dir)?
      .collect::<Result<Vec<_>, _>>()?
      .into_iter()
      .map(|entry| entry.path())
      .filter(|path| matches!(path.extension().and_then(|ext| ext.to_str()), Some("yml" | "yaml")))
      .collect();
    workflow_paths.sort();
    for path in workflow_paths {
      let Some(name) = path.file_name().and_then(|s| s.to_str()) else { continue };
      let rel_path = format!(".github/workflows/{name}");
      let text = fs::read_to_string(&path)?;
      findings.extend(scan_workflow(&rel_path, &text));
    }
  }
  let makefile = root.join("Makefile.toml");
  if makefile.is_file() {
    let text = fs::read_to_string(&makefile)?;
    findings.extend(scan_makefile("Makefile.toml", &text));
  }
  Ok(findings)
}

pub(super) fn scan_workflow(rel_path: &str, text: &str) -> Vec<PythonDebtFinding> {
  let mut findings = Vec::new();
  let mut block: Option<(usize, bool)> = None;
  let mut heredoc_end: Option<String> = None;
  let mut pending = String::new();
  let mut pending_line = 0usize;

  for (idx, raw_line) in text.lines().enumerate() {
    let line_no = idx + 1;
    let indent = raw_line.bytes().take_while(|&b| b == b' ').count();
    let trimmed = raw_line.trim();

    if let Some((key_indent, folded)) = block {
      if trimmed.is_empty() {
        if heredoc_end.is_none() {
          flush_command(rel_path, &mut pending, &mut pending_line, &mut heredoc_end, &mut findings);
        }
        continue;
      }
      if indent > key_indent {
        if let Some(delim) = &heredoc_end {
          if trimmed == delim {
            heredoc_end = None;
          }
          continue;
        }
        if pending.is_empty() && trimmed.starts_with('#') {
          continue;
        }
        let continues = ends_with_unescaped_backslash(trimmed);
        let piece = if continues { trimmed.strip_suffix('\\').unwrap_or(trimmed).trim_end() } else { trimmed };
        append_piece(&mut pending, &mut pending_line, line_no, piece);
        if !continues && !folded {
          flush_command(rel_path, &mut pending, &mut pending_line, &mut heredoc_end, &mut findings);
        }
        continue;
      }
      flush_command(rel_path, &mut pending, &mut pending_line, &mut heredoc_end, &mut findings);
      block = None;
      heredoc_end = None;
    }

    if trimmed.is_empty() || trimmed.starts_with('#') {
      continue;
    }
    if let Some((key_indent, value)) = parse_run_key(raw_line) {
      if let Some(folded) = block_scalar_folded(value) {
        block = Some((key_indent, folded));
      } else if !value.is_empty() {
        let command = strip_yaml_quotes(value);
        if line_invokes_python(command) {
          findings.push(PythonDebtFinding {
            path:    rel_path.to_owned(),
            line:    line_no,
            snippet: make_snippet(command),
          });
        }
      }
    }
  }
  flush_command(rel_path, &mut pending, &mut pending_line, &mut heredoc_end, &mut findings);
  findings
}

fn append_piece(pending: &mut String, pending_line: &mut usize, line_no: usize, piece: &str) {
  if pending.is_empty() {
    *pending_line = line_no;
  } else if !piece.is_empty() {
    pending.push(' ');
  }
  pending.push_str(piece);
}

fn flush_command(
  rel_path: &str,
  pending: &mut String,
  pending_line: &mut usize,
  heredoc_end: &mut Option<String>,
  findings: &mut Vec<PythonDebtFinding>,
) {
  if pending.is_empty() {
    return;
  }
  if line_invokes_python(pending) {
    findings.push(PythonDebtFinding {
      path:    rel_path.to_owned(),
      line:    *pending_line,
      snippet: make_snippet(pending),
    });
  }
  if let Some(delim) = heredoc_delimiter(pending) {
    *heredoc_end = Some(delim);
  }
  pending.clear();
  *pending_line = 0;
}

fn parse_run_key(raw_line: &str) -> Option<(usize, &str)> {
  let lead = raw_line.bytes().take_while(|&b| b == b' ').count();
  let rest = &raw_line[lead..];
  let (offset, key_part) = if let Some(after_dash) = rest.strip_prefix('-') {
    let spaces = after_dash.bytes().take_while(|&b| b == b' ').count();
    if spaces == 0 {
      return None;
    }
    (1 + spaces, &after_dash[spaces..])
  } else {
    (0, rest)
  };
  let after_run = key_part.strip_prefix("run:")?;
  if !after_run.is_empty() && !after_run.starts_with([' ', '\t']) {
    return None;
  }
  Some((lead + offset, after_run.trim()))
}

fn block_scalar_folded(value: &str) -> Option<bool> {
  let head = value.split('#').next().unwrap_or("").trim();
  let mut chars = head.chars();
  let folded = match chars.next()? {
    | '|' => false,
    | '>' => true,
    | _ => return None,
  };
  if chars.all(|ch| matches!(ch, '-' | '+' | '1'..='9')) {
    Some(folded)
  } else {
    None
  }
}

fn strip_yaml_quotes(value: &str) -> &str {
  if value.len() >= 2
    && ((value.starts_with('"') && value.ends_with('"')) || (value.starts_with('\'') && value.ends_with('\'')))
  {
    &value[1..value.len() - 1]
  } else {
    value
  }
}

fn ends_with_unescaped_backslash(text: &str) -> bool {
  let count = text.bytes().rev().take_while(|&b| b == b'\\').count();
  count % 2 == 1
}

fn heredoc_delimiter(cmd: &str) -> Option<String> {
  let bytes = cmd.as_bytes();
  let mut i = 0;
  let mut quote: u8 = 0;
  let mut arith_stack: Vec<usize> = Vec::new();
  while i < bytes.len() {
    let b = bytes[i];
    if quote != 0 {
      if b == b'\\' && quote == b'"' && i + 1 < bytes.len() {
        i += 2;
        continue;
      }
      if b == quote {
        quote = 0;
      }
      i += 1;
      continue;
    }
    if b == b'\\' && i + 1 < bytes.len() {
      i += 2;
      continue;
    }
    if b == b'\'' || b == b'"' {
      quote = b;
      i += 1;
      continue;
    }
    if b == b'#'
      && arith_stack.is_empty()
      && (i == 0 || matches!(bytes[i - 1], b' ' | b'\t' | b';' | b'&' | b'|' | b'(' | b')'))
    {
      break;
    }
    if b == b'$' && bytes.get(i + 1) == Some(&b'(') && bytes.get(i + 2) == Some(&b'(') {
      arith_stack.push(0);
      i += 3;
      continue;
    }
    if let Some(inner_parens) = arith_stack.last_mut() {
      match b {
        | b'(' => {
          *inner_parens += 1;
          i += 1;
        },
        | b')' if *inner_parens > 0 => {
          *inner_parens -= 1;
          i += 1;
        },
        | b')' => {
          let close_len = if bytes.get(i + 1) == Some(&b')') { 2 } else { 1 };
          arith_stack.pop();
          i += close_len;
        },
        | _ => i += 1,
      }
      continue;
    }
    if b == b'(' && bytes.get(i + 1) == Some(&b'(') {
      arith_stack.push(0);
      i += 2;
      continue;
    }
    if b == b'<' && bytes.get(i + 1) == Some(&b'<') {
      if matches!(bytes.get(i + 2), Some(b'<' | b'=')) {
        i += 3;
        continue;
      }
      if let Some(delim) = parse_heredoc_delimiter(cmd, i + 2) {
        return Some(delim);
      }
      i += 2;
      continue;
    }
    i += 1;
  }
  None
}

fn parse_heredoc_delimiter(cmd: &str, mut j: usize) -> Option<String> {
  let bytes = cmd.as_bytes();
  if bytes.get(j) == Some(&b'-') {
    j += 1;
  }
  while matches!(bytes.get(j), Some(b' ' | b'\t')) {
    j += 1;
  }
  let delim_quote = matches!(bytes.get(j), Some(b'\'' | b'"')).then(|| {
    let q = bytes[j];
    j += 1;
    q
  });
  let start = j;
  while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || matches!(bytes[j], b'_' | b'-')) {
    j += 1;
  }
  (j > start && delim_quote.is_none_or(|q| bytes.get(j) == Some(&q))).then(|| cmd[start..j].to_owned())
}

pub(super) fn scan_makefile(rel_path: &str, text: &str) -> Vec<PythonDebtFinding> {
  let mut findings = Vec::new();
  let mut in_task = false;
  let mut task_command: Option<String> = None;
  let mut task_args: Option<(usize, Vec<String>)> = None;
  let mut in_args_array = false;
  let mut in_script_array = false;
  let mut multiline_delim: Option<&'static str> = None;

  for (idx, raw_line) in text.lines().enumerate() {
    let line_no = idx + 1;
    let trimmed = raw_line.trim();
    if let Some(delim) = multiline_delim {
      let body = match raw_line.find(delim) {
        | Some(pos) => {
          multiline_delim = None;
          &raw_line[..pos]
        },
        | None => raw_line,
      };
      push_script_finding(rel_path, line_no, body, &mut findings);
      continue;
    }
    if in_args_array {
      if let Some((_, items)) = task_args.as_mut() {
        items.extend(extract_toml_strings(trimmed));
      }
      in_args_array = !array_closes(trimmed);
      continue;
    }
    if in_script_array {
      for item in extract_toml_strings(trimmed) {
        push_script_finding(rel_path, line_no, &item, &mut findings);
      }
      in_script_array = !array_closes(trimmed);
      continue;
    }
    if trimmed.is_empty() || trimmed.starts_with('#') {
      continue;
    }
    if trimmed.starts_with('[') {
      flush_makefile_task(rel_path, &task_command, &task_args, &mut findings);
      in_task = trimmed.starts_with("[tasks.") || trimmed.starts_with("[[tasks.");
      task_command = None;
      task_args = None;
      continue;
    }
    if !in_task {
      continue;
    }
    let Some((raw_key, raw_val)) = trimmed.split_once('=') else { continue };
    let key = raw_key.trim();
    let val = raw_val.trim();
    match key {
      | "command" | "script_runner" => {
        if let Some(cmd) = extract_toml_strings(val).into_iter().next() {
          if key == "command" {
            task_command = Some(cmd.clone());
          }
          if is_python_executable(&cmd) || is_py_script_path(&cmd) {
            findings.push(PythonDebtFinding {
              path:    rel_path.to_owned(),
              line:    line_no,
              snippet: make_snippet(&format!("{key} = \"{cmd}\"")),
            });
          }
        }
      },
      | "args" if val.starts_with('[') => {
        task_args = Some((line_no, extract_toml_strings(val)));
        in_args_array = !array_closes(val);
      },
      | "script" => {
        (in_script_array, multiline_delim) = scan_makefile_script_value(rel_path, line_no, val, &mut findings);
      },
      | _ => (),
    }
  }
  flush_makefile_task(rel_path, &task_command, &task_args, &mut findings);
  findings
}

fn scan_makefile_script_value(
  rel_path: &str,
  line_no: usize,
  val: &str,
  findings: &mut Vec<PythonDebtFinding>,
) -> (bool, Option<&'static str>) {
  if let Some(delim) = ["\"\"\"", "'''"].into_iter().find(|d| val.starts_with(d)) {
    let after = &val[delim.len()..];
    let (body, next_delim) = match after.find(delim) {
      | Some(pos) => (&after[..pos], None),
      | None => (after, Some(delim)),
    };
    push_script_finding(rel_path, line_no, body, findings);
    return (false, next_delim);
  }
  if val.starts_with('[') {
    for item in extract_toml_strings(val) {
      push_script_finding(rel_path, line_no, &item, findings);
    }
    return (!array_closes(val), None);
  }
  if let Some(script_line) = extract_toml_strings(val).into_iter().next() {
    push_script_finding(rel_path, line_no, &script_line, findings);
  }
  (false, None)
}

fn push_script_finding(rel_path: &str, line_no: usize, raw_script: &str, findings: &mut Vec<PythonDebtFinding>) {
  let script_line = raw_script.trim();
  if !script_line.is_empty() && !script_line.starts_with('#') && line_invokes_python(script_line) {
    findings.push(PythonDebtFinding {
      path:    rel_path.to_owned(),
      line:    line_no,
      snippet: make_snippet(script_line),
    });
  }
}

fn flush_makefile_task(
  rel_path: &str,
  task_command: &Option<String>,
  task_args: &Option<(usize, Vec<String>)>,
  findings: &mut Vec<PythonDebtFinding>,
) {
  let (Some(cmd), Some((args_line, args))) = (task_command, task_args) else { return };
  if is_python_executable(cmd) || is_py_script_path(cmd) {
    return;
  }
  let mut segment = Vec::with_capacity(args.len() + 1);
  segment.push(cmd.clone());
  segment.extend(args.iter().cloned());
  let shell_invokes = is_shell_executable(cmd) && shell_c_arg_invokes_python(args);
  if segment_invokes_python(&segment) || shell_invokes {
    let snippet = make_snippet(&segment.join(" "));
    findings.push(PythonDebtFinding { path: rel_path.to_owned(), line: *args_line, snippet });
  }
}

fn is_shell_executable(cmd: &str) -> bool {
  let base = cmd.rsplit('/').next().unwrap_or(cmd);
  matches!(base, "sh" | "bash" | "zsh" | "dash" | "pwsh" | "cmd")
}

fn shell_c_arg_invokes_python(args: &[String]) -> bool {
  for pair in args.windows(2) {
    if matches!(pair[0].as_str(), "-c" | "-ec" | "-lc" | "-euc" | "-euoc" | "/c" | "/C")
      && line_invokes_python(&pair[1])
    {
      return true;
    }
  }
  false
}

fn extract_toml_strings(line: &str) -> Vec<String> {
  let mut out = Vec::new();
  let bytes = line.as_bytes();
  let mut i = 0;
  while i < bytes.len() {
    match bytes[i] {
      | b'#' => break,
      | b'"' => {
        i += 1;
        let mut s = String::new();
        while i < bytes.len() && bytes[i] != b'"' {
          if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 1;
          }
          let ch = line[i..].chars().next().unwrap_or('\0');
          s.push(ch);
          i += ch.len_utf8();
        }
        out.push(s);
        i = (i + 1).min(bytes.len());
      },
      | b'\'' => {
        i += 1;
        let start = i;
        while i < bytes.len() && bytes[i] != b'\'' {
          i += 1;
        }
        out.push(line[start..i].to_owned());
        i = (i + 1).min(bytes.len());
      },
      | _ => i += 1,
    }
  }
  out
}

fn array_closes(line: &str) -> bool {
  let bytes = line.as_bytes();
  let mut i = 0;
  let mut quote: u8 = 0;
  while i < bytes.len() {
    let b = bytes[i];
    if quote != 0 {
      if b == b'\\' && quote == b'"' && i + 1 < bytes.len() {
        i += 2;
        continue;
      }
      if b == quote {
        quote = 0;
      }
      i += 1;
      continue;
    }
    match b {
      | b'#' => break,
      | b'"' | b'\'' => quote = b,
      | b']' => return true,
      | _ => (),
    }
    i += 1;
  }
  false
}

pub(super) fn line_invokes_python(line: &str) -> bool {
  split_command_segments(line).iter().any(|segment| segment_invokes_python(segment))
}

fn split_command_segments(line: &str) -> Vec<Vec<String>> {
  let mut segments: Vec<Vec<String>> = Vec::new();
  let mut current_seg: Vec<String> = Vec::new();
  let mut current_word = String::new();
  let mut quote: u8 = 0;
  let mut subst_stack: Vec<u8> = Vec::new();
  let mut chars = line.chars().peekable();

  while let Some(ch) = chars.next() {
    match quote {
      | b'\'' => {
        if ch == '\'' {
          quote = 0;
        } else {
          current_word.push(ch);
        }
      },
      | b'"' => match ch {
        | '"' => quote = 0,
        | '\\' => {
          if let Some(next) = chars.next() {
            current_word.push(next);
          }
        },
        | '$' if chars.peek() == Some(&'(') => {
          chars.next();
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          subst_stack.push(b'"');
          quote = 0;
        },
        | '`' => {
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          subst_stack.push(b'"');
          quote = 0;
        },
        | _ => current_word.push(ch),
      },
      | _ => match ch {
        | '#' if current_word.is_empty() => break,
        | ' ' | '\t' => push_word(&mut current_seg, &mut current_word),
        | '\'' => quote = b'\'',
        | '"' => quote = b'"',
        | '\\' => {
          if let Some(next) = chars.next() {
            current_word.push(next);
          }
        },
        | '$' if chars.peek() == Some(&'(') => {
          chars.next();
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          subst_stack.push(0);
        },
        | '<' | '>' if chars.peek() == Some(&'(') => {
          chars.next();
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          subst_stack.push(0);
        },
        | ')' => {
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          if let Some(prev_quote) = subst_stack.pop() {
            quote = prev_quote;
          }
        },
        | '`' => {
          push_segment(&mut segments, &mut current_seg, &mut current_word);
          if let Some(prev_quote) = subst_stack.pop() {
            quote = prev_quote;
          } else {
            subst_stack.push(0);
          }
        },
        | ';' | '|' | '&' | '(' | '{' | '}' => {
          push_segment(&mut segments, &mut current_seg, &mut current_word);
        },
        | _ => current_word.push(ch),
      },
    }
  }
  push_segment(&mut segments, &mut current_seg, &mut current_word);
  segments
}

fn push_word(seg: &mut Vec<String>, word: &mut String) {
  if !word.is_empty() {
    seg.push(std::mem::take(word));
  }
}

fn push_segment(segments: &mut Vec<Vec<String>>, seg: &mut Vec<String>, word: &mut String) {
  push_word(seg, word);
  if !seg.is_empty() {
    segments.push(std::mem::take(seg));
  }
}

fn segment_invokes_python(words: &[String]) -> bool {
  let mut i = 0;
  while i < words.len() {
    let word = words[i].as_str();
    if matches!(
      word,
      "if"
        | "elif"
        | "then"
        | "else"
        | "do"
        | "while"
        | "until"
        | "!"
        | "time"
        | "nohup"
        | "exec"
        | "command"
        | "builtin"
    ) || is_env_assignment(word)
    {
      i += 1;
      continue;
    }
    if word == "env" {
      i += 1;
      while i < words.len() && (words[i].starts_with('-') || is_env_assignment(&words[i])) {
        let takes_value = matches!(words[i].as_str(), "-u" | "-C" | "-S");
        i += if takes_value { 2 } else { 1 };
      }
      continue;
    }
    if word == "timeout" {
      i += 1;
      while i < words.len() && words[i].starts_with('-') {
        let takes_value = matches!(words[i].as_str(), "-k" | "-s" | "--kill-after" | "--signal");
        i += if takes_value { 2 } else { 1 };
      }
      if i < words.len() {
        i += 1;
      }
      continue;
    }
    break;
  }
  let Some(head) = words.get(i).map(String::as_str) else { return false };
  if is_python_executable(head) || is_py_script_path(head) {
    return true;
  }
  let base = head.rsplit('/').next().unwrap_or(head);
  if base == "uv" && words.get(i + 1).map(String::as_str) == Some("run") {
    return uv_run_invokes_python(&words[i + 2..]);
  }
  false
}

fn uv_run_invokes_python(args: &[String]) -> bool {
  let mut i = 0;
  while i < args.len() {
    let arg = args[i].as_str();
    if arg == "--" {
      i += 1;
      break;
    }
    if arg == "--script" {
      return true;
    }
    if matches!(
      arg,
      "--with"
        | "-w"
        | "--python"
        | "-p"
        | "--project"
        | "--directory"
        | "-C"
        | "--group"
        | "--extra"
        | "--with-requirements"
        | "--from"
        | "--index-url"
        | "--extra-index-url"
        | "--python-preference"
        | "--env-file"
    ) {
      i += 2;
      continue;
    }
    if arg.starts_with('-') {
      i += 1;
      continue;
    }
    break;
  }
  args.get(i).is_some_and(|target| is_python_executable(target) || is_py_script_path(target))
}

fn is_env_assignment(word: &str) -> bool {
  let Some((name, _)) = word.split_once('=') else { return false };
  let mut bytes = name.bytes();
  let Some(first) = bytes.next() else { return false };
  (first.is_ascii_alphabetic() || first == b'_') && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn is_python_executable(word: &str) -> bool {
  let base = word.rsplit('/').next().unwrap_or(word);
  if matches!(base, "python" | "python2" | "python3" | "pypy" | "pypy3" | "pytest") {
    return true;
  }
  let rest = base.strip_prefix("python3.").or_else(|| base.strip_prefix("python2."));
  rest.is_some_and(|minor| !minor.is_empty() && minor.bytes().all(|b| b.is_ascii_digit()))
}

fn is_py_script_path(word: &str) -> bool {
  word.len() > 3
    && word.ends_with(".py")
    && !word.starts_with('-')
    && !word.contains('*')
    && !word.contains('?')
    && !word.contains("://")
}

fn make_snippet(text: &str) -> String {
  let compact = text.split_whitespace().collect::<Vec<_>>().join(" ");
  let mut chars = compact.chars();
  let prefix: String = chars.by_ref().take(MAX_SNIPPET_CHARS).collect();
  if chars.next().is_some() {
    let trimmed: String = prefix.chars().take(MAX_SNIPPET_CHARS - 3).collect();
    format!("{trimmed}...")
  } else {
    prefix
  }
}

#[cfg(test)]
#[path = "python_debt_test.rs"]
mod tests;
