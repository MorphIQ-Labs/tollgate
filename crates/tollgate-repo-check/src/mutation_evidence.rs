//! What a "caught" mutant rests on.
//!
//! cargo-mutants calls a mutant caught whenever its test run fails, and under
//! nextest a test stopped at its time limit fails the run. It also cancels the
//! run, so the tests that assert the mutated behaviour may never start. A slow
//! host can therefore turn an untested mutant into a pass. A catch is evidence
//! only when some test finished and failed, or when the hang itself is the
//! behaviour a named test witnesses (GH-114).

use std::{fs, path::Path};

use serde_json::Value;

/// Nextest statuses that say a test ran to a failure of its own.
const FAILURES: &[&str] = &[
    "FAIL",
    "FAIL + LEAK",
    "LEAK-FAIL",
    "ABORT",
    "SIGABRT",
    "SIGBUS",
    "SIGFPE",
    "SIGILL",
    "SIGSEGV",
    "SIGTRAP",
];

/// The nextest status of a test stopped at its time limit.
const TIMEOUT: &str = "TIMEOUT";

/// A mutant whose hang is the witnessed behaviour.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Hang {
    /// The mutant's name without its line and column, so that it survives
    /// edits elsewhere in the file: `path: replace a with b in f`.
    pub mutant: String,
    /// The test that must be among those that timed out, as nextest prints it:
    /// `binary-id test::name`.
    pub test: String,
}

/// A caught mutant that no test's own failure supports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unproven {
    /// The full name, with line and column, as `cargo mutants --list` shows it.
    pub mutant: String,
    /// The tests stopped at their time limit; empty when the log names none.
    pub timed_out: Vec<String>,
}

/// What one report's catches amount to.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Evidence {
    /// Catches with a test's own failure behind them.
    pub proven: Vec<String>,
    /// Catches accepted because the named test is the witness of the hang.
    pub hangs: Vec<String>,
    /// Catches that prove nothing.
    pub unproven: Vec<Unproven>,
}

impl Evidence {
    /// The names in `expected` (anchored patterns, as [`pattern`] writes them)
    /// that this report accounts for in none of its lists.
    pub fn missing<'a>(&self, expected: &'a [String]) -> Vec<&'a str> {
        let reported: Vec<String> = self
            .proven
            .iter()
            .chain(&self.hangs)
            .chain(self.unproven.iter().map(|u| &u.mutant))
            .map(|name| pattern(name))
            .collect();
        expected
            .iter()
            .filter(|want| !reported.contains(want))
            .map(String::as_str)
            .collect()
    }
}

/// A regular expression matching exactly `name`.
pub fn pattern(name: &str) -> String {
    let mut out = String::from("^");
    for c in name.chars() {
        if r"\.+*?()|[]{}^$#&-~".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('$');
    out
}

/// `path:line:column: description` as `path: description`.
pub fn without_position(name: &str) -> String {
    let Some((location, description)) = name.split_once(": ") else {
        return name.to_owned();
    };
    let mut path = location;
    for _ in 0..2 {
        match path.rsplit_once(':') {
            Some((head, number)) if number.parse::<u32>().is_ok() => path = head,
            _ => break,
        }
    }
    format!("{path}: {description}")
}

fn without_colour(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some((head, tail)) = rest.split_once("\u{1b}[") {
        out.push_str(head);
        rest = tail.split_once('m').map_or("", |(_, after)| after);
    }
    out.push_str(rest);
    out
}

/// The status and test of a nextest result line:
/// `  STATUS [ 0.1s] (n/m) binary-id test::name`.
fn result_line(line: &str) -> Option<(&str, String)> {
    let (status, rest) = line.trim_start().split_once('[')?;
    let status = status.trim_end();
    if status != TIMEOUT && !FAILURES.contains(&status) {
        return None;
    }
    let (_, mut test) = rest.split_once(']')?;
    test = test.trim();
    if test.starts_with('(') {
        test = test.split_once(')')?.1.trim_start();
    }
    Some((
        status,
        test.split_whitespace().collect::<Vec<_>>().join(" "),
    ))
}

/// Judge one caught mutant by its log.
fn judge(log: &str, hangs: &[Hang], evidence: &mut Evidence) -> Result<(), String> {
    // cargo-mutants opens each log with a blank line.
    let name = log
        .lines()
        .find(|line| !line.is_empty())
        .and_then(|line| line.strip_prefix("*** "))
        .ok_or("a mutant log does not begin with its mutant's name")?
        .to_owned();
    let mut timed_out = Vec::new();
    for line in log.lines() {
        let line = without_colour(line);
        match result_line(&line) {
            Some((TIMEOUT, test)) => timed_out.push(test),
            Some(_) => {
                evidence.proven.push(name);
                return Ok(());
            }
            None => {}
        }
    }
    timed_out.sort();
    timed_out.dedup();
    let stable = without_position(&name);
    if hangs
        .iter()
        .any(|hang| hang.mutant == stable && timed_out.contains(&hang.test))
    {
        evidence.hangs.push(name);
    } else {
        evidence.unproven.push(Unproven {
            mutant: name,
            timed_out,
        });
    }
    Ok(())
}

fn read(path: &Path) -> Result<String, String> {
    fs::read(path)
        .map(|bytes| String::from_utf8_lossy(&bytes).into_owned())
        .map_err(|e| format!("cannot read {}: {e}", path.display()))
}

/// The allowlist: a JSON array of `{"mutant", "test", "reason"}`, every field
/// required and non-empty. An entry is an argument that a hang is the witnessed
/// behaviour, so one without its reason is refused.
pub fn allowlist(path: &Path) -> Result<Vec<Hang>, String> {
    let invalid = |what: &str| format!("{}: {what}", path.display());
    let value: Value = serde_json::from_str(&read(path)?).map_err(|e| invalid(&e.to_string()))?;
    let entries = value
        .as_array()
        .ok_or_else(|| invalid("expected an array"))?;
    entries
        .iter()
        .map(|entry| {
            let field = |key: &str| {
                entry
                    .get(key)
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                    .map(str::to_owned)
                    .ok_or_else(|| invalid(&format!("every entry needs a non-empty \"{key}\"")))
            };
            field("reason")?;
            Ok(Hang {
                mutant: field("mutant")?,
                test: field("test")?,
            })
        })
        .collect()
}

/// Judge every catch in a cargo-mutants report directory (`mutants.out`).
///
/// A report with no outcomes is accepted only if it also claims no catch.
pub fn check(report: &Path, hangs: &[Hang]) -> Result<Evidence, String> {
    if !report.is_dir() {
        return Err(format!("no mutation report at {}", report.display()));
    }
    let outcomes = report.join("outcomes.json");
    let caught = report.join("caught.txt");
    let claimed = if caught.exists() {
        read(&caught)?.lines().filter(|l| !l.is_empty()).count()
    } else {
        0
    };
    let mut evidence = Evidence::default();
    if outcomes.exists() {
        let value: Value = serde_json::from_str(&read(&outcomes)?)
            .map_err(|e| format!("{}: {e}", outcomes.display()))?;
        let list = value["outcomes"]
            .as_array()
            .ok_or_else(|| format!("{}: no outcomes array", outcomes.display()))?;
        for outcome in list {
            if outcome["summary"].as_str() != Some("CaughtMutant") {
                continue;
            }
            let log = outcome["log_path"]
                .as_str()
                .ok_or("a caught mutant has no log_path")?;
            judge(&read(&report.join(log))?, hangs, &mut evidence)?;
        }
    }
    let judged = evidence.proven.len() + evidence.hangs.len() + evidence.unproven.len();
    if judged != claimed {
        return Err(format!(
            "the report claims {claimed} caught mutants and {judged} could be judged"
        ));
    }
    Ok(evidence)
}
