use std::{env, ffi::OsString, fs, path::PathBuf, process::ExitCode};

use tollgate_repo_check::cli::information;
use tollgate_repo_check::mutation_evidence::{allowlist, check};

const NAME: &str = "check_mutation_evidence";
const USAGE: &str = "Usage: check_mutation_evidence [--allow FILE] [--expect FILE] [--unproven FILE] [--] REPORT\n\nJudges every caught mutant in a cargo-mutants report directory (mutants.out).\nA catch resting only on tests stopped at their time limit proves nothing\nunless --allow names that mutant and one of those tests.\n\n--expect names patterns the report must account for, one per line.\n--unproven receives a pattern for each unproven mutant, for `cargo mutants --re`.\n\nExit status: 0 every catch is evidence, 3 some are not, 1 no verdict.";

/// Distinct from an error, so the gate reruns only on a real verdict.
const UNPROVEN: u8 = 3;

#[derive(Default)]
struct Args {
    allow: Option<PathBuf>,
    expect: Option<PathBuf>,
    unproven: Option<PathBuf>,
    report: Option<PathBuf>,
}

fn parse(args: Vec<OsString>) -> Result<Args, String> {
    let mut parsed = Args::default();
    let mut args = args.into_iter();
    let mut terminated = false;
    while let Some(arg) = args.next() {
        let slot = match arg.to_str() {
            Some("--") if !terminated => {
                terminated = true;
                continue;
            }
            Some("--allow") if !terminated => &mut parsed.allow,
            Some("--expect") if !terminated => &mut parsed.expect,
            Some("--unproven") if !terminated => &mut parsed.unproven,
            _ if !terminated && arg.to_string_lossy().starts_with('-') => {
                return Err(format!("unknown option: {}", arg.to_string_lossy()));
            }
            _ => {
                if parsed.report.replace(arg.into()).is_some() {
                    return Err("expected one report directory".into());
                }
                continue;
            }
        };
        let value = args
            .next()
            .ok_or_else(|| format!("{} needs a file", arg.to_string_lossy()))?;
        if slot.replace(value.into()).is_some() {
            return Err(format!("{} was given twice", arg.to_string_lossy()));
        }
    }
    Ok(parsed)
}

fn run() -> Result<ExitCode, String> {
    let args: Vec<OsString> = env::args_os().skip(1).collect();
    if let Some(text) = information(&args, NAME, USAGE) {
        println!("{text}");
        return Ok(ExitCode::SUCCESS);
    }
    let args = parse(args)?;
    let report = args.report.ok_or("expected a report directory")?;
    let hangs = match &args.allow {
        Some(path) => allowlist(path)?,
        None => Vec::new(),
    };
    let expected: Vec<String> = match &args.expect {
        Some(path) => fs::read_to_string(path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?
            .lines()
            .filter(|line| !line.is_empty())
            .map(str::to_owned)
            .collect(),
        None => Vec::new(),
    };
    let evidence = check(&report, &hangs)?;
    if let Some(path) = &args.unproven {
        let patterns: String = evidence
            .unproven
            .iter()
            .map(|u| {
                format!(
                    "{}\n",
                    tollgate_repo_check::mutation_evidence::pattern(&u.mutant)
                )
            })
            .collect();
        fs::write(path, patterns).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    }
    for name in &evidence.hangs {
        println!("mutation evidence: allowed hang: {name}");
    }
    for unproven in &evidence.unproven {
        eprintln!("mutation evidence: unproven: {}", unproven.mutant);
        for test in &unproven.timed_out {
            eprintln!("    timed out: {test}");
        }
    }
    let missing = evidence.missing(&expected);
    if !missing.is_empty() {
        return Err(format!(
            "the report does not show these as caught: {}",
            missing.join(", ")
        ));
    }
    println!(
        "mutation evidence: {} proven, {} allowed hangs, {} unproven",
        evidence.proven.len(),
        evidence.hangs.len(),
        evidence.unproven.len()
    );
    Ok(if evidence.unproven.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(UNPROVEN)
    })
}

fn main() -> ExitCode {
    run().unwrap_or_else(|message| {
        eprintln!("mutation evidence: {message}");
        ExitCode::FAILURE
    })
}
