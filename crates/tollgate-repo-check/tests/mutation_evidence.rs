//! A catch is evidence only when a test finished and failed (GH-114).

use std::{fs, path::Path, process::Command};

use tollgate_repo_check::mutation_evidence::{
    Evidence, Hang, Unproven, allowlist, check, pattern, without_position,
};

const NAME: &str = "crates/a/src/lib.rs:312:9: replace Requests::requested with ()";
const STABLE: &str = "crates/a/src/lib.rs: replace Requests::requested with ()";

/// Nextest's colouring, as CI writes it.
fn coloured(status: &str, test: &str) -> String {
    format!(
        "\u{1b}[31;1m        {status}\u{1b}[0m [  10.003s] (  24/1664) \
         \u{1b}[35;1ma::api\u{1b}[0m \u{1b}[34;1m{test}\u{1b}[0m"
    )
}

fn log(name: &str, lines: &[String]) -> String {
    format!(
        "\n*** {name}\n    test result: FAILED. printed by a test\n{}\n",
        lines.join("\n")
    )
}

/// A report directory holding one caught mutant per log, and one missed one
/// whose log is absent because nothing may read it.
fn report(logs: &[String]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("scratch report");
    fs::create_dir(dir.path().join("log")).expect("log directory");
    let mut outcomes = vec![r#"{"summary":"MissedMutant","log_path":"log/absent"}"#.to_owned()];
    for (index, text) in logs.iter().enumerate() {
        fs::write(dir.path().join(format!("log/{index}.log")), text).expect("write log");
        outcomes.push(format!(
            r#"{{"summary":"CaughtMutant","log_path":"log/{index}.log"}}"#
        ));
    }
    fs::write(
        dir.path().join("outcomes.json"),
        format!(r#"{{"outcomes":[{}]}}"#, outcomes.join(",")),
    )
    .expect("write outcomes");
    fs::write(dir.path().join("caught.txt"), "caught\n".repeat(logs.len())).expect("write caught");
    dir
}

fn judged(lines: &[String], hangs: &[Hang]) -> Evidence {
    check(report(&[log(NAME, lines)]).path(), hangs).expect("a verdict")
}

fn hang(mutant: &str, test: &str) -> Hang {
    Hang {
        mutant: mutant.into(),
        test: test.into(),
    }
}

#[test]
fn a_catch_resting_only_on_timeouts_is_unproven() {
    let evidence = judged(
        &[
            coloured("TIMEOUT", "waits"),
            coloured("TIMEOUT", "also"),
            // Nextest repeats results in its summary.
            coloured("TIMEOUT", "waits"),
        ],
        &[],
    );
    assert_eq!(
        evidence,
        Evidence {
            unproven: vec![Unproven {
                mutant: NAME.into(),
                timed_out: vec!["a::api also".into(), "a::api waits".into()],
            }],
            ..Evidence::default()
        }
    );
}

#[test]
fn any_test_that_finished_and_failed_is_evidence() {
    for status in [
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
    ] {
        let evidence = judged(
            &[coloured("TIMEOUT", "waits"), coloured(status, "asserts")],
            &[],
        );
        assert_eq!(evidence.proven, [NAME], "{status}");
        assert!(evidence.unproven.is_empty(), "{status}");
    }
}

#[test]
fn output_that_names_no_failed_test_is_not_evidence() {
    for line in [
        "  Cancelling due to test failure: 3 tests still running",
        "        PASS [   0.010s] a::api asserts",
        "        SLOW [> 5.000s] a::api asserts",
        "    FAIL is only a word here",
        "    assertion FAIL [x]",
    ] {
        let evidence = judged(&[line.to_owned()], &[]);
        assert!(evidence.proven.is_empty(), "{line}");
        assert_eq!(
            evidence.unproven[0].timed_out,
            Vec::<String>::new(),
            "{line}"
        );
    }
}

#[test]
fn a_named_hang_is_accepted_only_for_its_mutant_and_its_test() {
    let lines = [coloured("TIMEOUT", "waits")];
    let allowed = judged(&lines, &[hang(STABLE, "a::api waits")]);
    assert_eq!(allowed.hangs, [NAME]);
    assert!(allowed.unproven.is_empty() && allowed.proven.is_empty());

    for other in [
        hang(STABLE, "a::api another"),
        hang(
            "crates/b/src/lib.rs: replace Requests::requested with ()",
            "a::api waits",
        ),
    ] {
        assert_eq!(judged(&lines, &[other]).unproven.len(), 1);
    }
}

#[test]
fn a_line_without_a_progress_counter_names_its_test() {
    let evidence = judged(&["     TIMEOUT [  10.0s] a::api   waits".to_owned()], &[]);
    assert_eq!(evidence.unproven[0].timed_out, ["a::api waits"]);
}

#[test]
fn a_position_is_dropped_and_nothing_else() {
    assert_eq!(without_position(NAME), STABLE);
    assert_eq!(
        without_position("src/a.rs:7: delete ! in f"),
        "src/a.rs: delete ! in f"
    );
    assert_eq!(
        without_position("src/a.rs: replace a::b with c: d"),
        "src/a.rs: replace a::b with c: d"
    );
    assert_eq!(without_position("no position"), "no position");
    // Only numbers are positions.
    assert_eq!(
        without_position("dir:a.rs: delete ! in f"),
        "dir:a.rs: delete ! in f"
    );
}

#[test]
fn a_pattern_matches_only_its_own_name() {
    assert_eq!(
        pattern(r"a.rs:1:2: replace f -> [u8; 1] with (x|y)? {} *+^$#&~\"),
        r"^a\.rs:1:2: replace f \-> \[u8; 1\] with \(x\|y\)\? \{\} \*\+\^\$\#\&\~\\$"
    );
}

#[test]
fn every_expected_mutant_must_appear_in_the_report() {
    let evidence = Evidence {
        proven: vec!["p".into()],
        hangs: vec!["h".into()],
        unproven: vec![Unproven {
            mutant: "u".into(),
            timed_out: vec![],
        }],
    };
    let expected: Vec<String> = ["p", "h", "u", "gone"].map(pattern).to_vec();
    assert_eq!(evidence.missing(&expected), ["^gone$"]);
}

#[test]
fn a_report_that_cannot_be_judged_is_an_error() {
    let missing = Path::new("no/such/report");
    assert!(
        check(missing, &[])
            .unwrap_err()
            .contains("no mutation report")
    );

    let nameless = report(&["FAIL".to_owned()]);
    assert!(
        check(nameless.path(), &[])
            .unwrap_err()
            .contains("mutant's name")
    );

    // A claimed catch with no outcome to judge it by.
    let short = report(&[log(NAME, &[])]);
    fs::write(short.path().join("caught.txt"), "one\ntwo\n").unwrap();
    assert!(
        check(short.path(), &[])
            .unwrap_err()
            .contains("claims 2 caught mutants and 1")
    );
    fs::remove_file(short.path().join("outcomes.json")).unwrap();
    assert!(
        check(short.path(), &[])
            .unwrap_err()
            .contains("claims 2 caught mutants and 0")
    );
}

#[test]
fn a_report_with_nothing_caught_and_no_outcomes_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(check(dir.path(), &[]), Ok(Evidence::default()));
}

#[test]
fn an_allowlist_entry_needs_every_field() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hangs.json");
    fs::write(&path, r#"[{"mutant":"m","test":"t","reason":"r"}]"#).unwrap();
    assert_eq!(allowlist(&path), Ok(vec![hang("m", "t")]));
    for bad in [
        "{}",
        "not json",
        r#"[{"test":"t","reason":"r"}]"#,
        r#"[{"mutant":"m","reason":"r"}]"#,
        r#"[{"mutant":"m","test":"t"}]"#,
        r#"[{"mutant":"m","test":"t","reason":" "}]"#,
    ] {
        fs::write(&path, bad).unwrap();
        assert!(allowlist(&path).is_err(), "{bad}");
    }
}

#[test]
fn the_checked_in_allowlist_is_readable() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    allowlist(&root.join(".cargo/mutation-hangs.json")).expect("a well-formed allowlist");
}

fn run(args: &[&std::ffi::OsStr]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_check_mutation_evidence"))
        .args(args)
        .output()
        .expect("the binary runs");
    (
        out.status.code(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn the_binary_exits_by_verdict_and_writes_what_to_rerun() {
    let proven = report(&[log(NAME, &[coloured("FAIL", "asserts")])]);
    let (code, out, _) = run(&[proven.path().as_os_str()]);
    assert_eq!(code, Some(0));
    assert!(
        out.contains("1 proven, 0 allowed hangs, 0 unproven"),
        "{out}"
    );

    let unproven = report(&[log(NAME, &[coloured("TIMEOUT", "waits")])]);
    let patterns = unproven.path().join("unproven.txt");
    let (code, out, err) = run(&[
        "--unproven".as_ref(),
        patterns.as_os_str(),
        "--".as_ref(),
        unproven.path().as_os_str(),
    ]);
    assert_eq!(code, Some(3), "{err}");
    assert!(out.contains("1 unproven"), "{out}");
    assert!(err.contains(NAME) && err.contains("a::api waits"), "{err}");
    assert_eq!(
        fs::read_to_string(&patterns).unwrap(),
        format!("{}\n", pattern(NAME))
    );

    // The rerun's report must account for what was asked of it.
    let (code, _, _) = run(&[
        "--expect".as_ref(),
        patterns.as_os_str(),
        proven.path().as_os_str(),
    ]);
    assert_eq!(code, Some(0));
    let empty = report(&[]);
    let (code, _, err) = run(&[
        "--expect".as_ref(),
        patterns.as_os_str(),
        empty.path().as_os_str(),
    ]);
    assert_eq!(code, Some(1));
    assert!(err.contains("does not show these as caught"), "{err}");

    let allow = unproven.path().join("allow.json");
    fs::write(
        &allow,
        format!(r#"[{{"mutant":"{STABLE}","test":"a::api waits","reason":"liveness"}}]"#),
    )
    .unwrap();
    let (code, out, _) = run(&[
        "--allow".as_ref(),
        allow.as_os_str(),
        unproven.path().as_os_str(),
    ]);
    assert_eq!(code, Some(0));
    assert!(out.contains(&format!("allowed hang: {NAME}")), "{out}");
}

#[test]
fn the_binary_handles_information_flags_and_refuses_bad_arguments() {
    for flag in ["--help", "--version"] {
        let (code, out, _) = run(&["--bogus".as_ref(), flag.as_ref()]);
        assert_eq!(code, Some(0), "{flag}");
        assert!(!out.is_empty());
    }
    for (args, message) in [
        (vec![], "expected a report directory"),
        (vec!["--bogus"], "unknown option"),
        (vec!["a", "b"], "expected one report directory"),
        (vec!["--allow"], "needs a file"),
        (vec!["--allow", "a", "--allow", "b"], "given twice"),
        (vec!["--expect", "no/such", "."], "cannot read"),
        (vec!["--", "--help"], "no mutation report at --help"),
        (vec!["--", "--"], "no mutation report at --"),
        // After the marker an option's spelling is only a path.
        (vec!["--", "--allow"], "no mutation report at --allow"),
        (vec!["--", "--expect"], "no mutation report at --expect"),
        (vec!["--", "--unproven"], "no mutation report at --unproven"),
    ] {
        let args: Vec<&std::ffi::OsStr> = args.iter().map(AsRef::as_ref).collect();
        let (code, _, err) = run(&args);
        assert_eq!(code, Some(1), "{args:?}");
        assert!(err.contains(message), "{args:?}: {err}");
    }
}
