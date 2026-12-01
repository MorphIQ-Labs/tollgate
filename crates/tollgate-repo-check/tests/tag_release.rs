//! `scripts/tag-release.sh` tags the commit its notes describe (GL-142).
//!
//! On GitLab, v0.29.0's tag went on the release *merge*, which also carried a
//! fix that reached the default branch after preparation: the tag contained
//! the fix while its CHANGELOG section omitted it. On GitHub, releases land by
//! squash on an up-to-date branch, so the release is one commit on the
//! first-parent history and later commits sit above it. These tests rebuild
//! those histories in scratch repositories and run the script in its dry-run
//! mode.
//!
//! The recovery tests run it for real against a local `origin` and a stand-in
//! `gh`, and fail it between pushing the tag and creating the release.
use std::path::Path;
use std::process::{Command, Output};

fn git(dir: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "t")
        .env("GIT_AUTHOR_EMAIL", "t@example.com")
        .env("GIT_COMMITTER_NAME", "t")
        .env("GIT_COMMITTER_EMAIL", "t@example.com")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("utf-8")
        .trim()
        .to_owned()
}

fn write(dir: &Path, path: &str, body: &str) {
    let full = dir.join(path);
    std::fs::create_dir_all(full.parent().expect("has a parent")).expect("dirs");
    std::fs::write(full, body).expect("write");
}

fn manifest(version: &str) -> String {
    format!("[workspace.package]\nversion = \"{version}\"\n")
}

/// A repository holding the script, with 0.1.0 released and one change since.
fn repository() -> tempfile::TempDir {
    let scratch = tempfile::tempdir().expect("scratch repository");
    let dir = scratch.path();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/tag-release.sh");
    write(
        dir,
        "scripts/tag-release.sh",
        &std::fs::read_to_string(script).expect("the script exists"),
    );
    git(dir, &["init", "-q", "-b", "main"]);
    write(dir, "Cargo.toml", &manifest("0.1.0"));
    write(
        dir,
        "CHANGELOG.md",
        "# Changelog\n\n## [0.1.0]\n\n- first\n",
    );
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "feat: the first change"]);
    git(dir, &["tag", "v0.1.0"]);
    write(dir, "src.txt", "released change\n");
    git(dir, &["add", "-A"]);
    git(
        dir,
        &["commit", "-q", "-m", "feat: the released change (#4)"],
    );
    scratch
}

/// The release as `prepare-release` writes it: the version bump and its
/// CHANGELOG section, in one commit with `subject`.
fn release(dir: &Path, subject: &str) -> String {
    write(dir, "Cargo.toml", &manifest("0.2.0"));
    write(
        dir,
        "CHANGELOG.md",
        "# Changelog\n\n## [0.2.0]\n\n- the released change (#4)\n\n## [0.1.0]\n\n- first\n",
    );
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", subject]);
    git(dir, &["rev-parse", "HEAD"])
}

fn tag_release(dir: &Path) -> Output {
    Command::new("sh")
        .arg("scripts/tag-release.sh")
        .current_dir(dir)
        .env("TAG_RELEASE_DRY_RUN", "1")
        .env("GIT_CONFIG_GLOBAL", "/dev/null")
        .output()
        .expect("the script runs")
}

fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[test]
fn a_squashed_release_is_tagged_at_its_own_commit_not_at_head() {
    let scratch = repository();
    let dir = scratch.path();
    let release_commit = release(dir, "chore: release v0.2.0 (#5)");
    // A fix lands after the release: it belongs to the next release, not v0.2.0.
    write(dir, "src.txt", "a later fix\n");
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "-m", "fix: a later fix (#6)"]);

    let output = tag_release(dir);
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        stdout(&output).trim(),
        format!("tag-release: would release v0.2.0 at {release_commit}")
    );
}

#[test]
fn a_release_subject_without_a_pull_request_number_is_recognised() {
    let scratch = repository();
    let dir = scratch.path();
    let release_commit = release(dir, "chore: release v0.2.0");

    let output = tag_release(dir);
    assert!(output.status.success(), "{output:?}");
    assert!(
        stdout(&output).contains(&format!("would release v0.2.0 at {release_commit}")),
        "{output:?}"
    );
}

#[test]
fn a_version_with_no_release_commit_is_not_tagged() {
    let scratch = repository();
    let dir = scratch.path();
    // The manifest is bumped by something other than a release commit.
    release(dir, "chore: bump the version by hand (#5)");

    let output = tag_release(dir);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("refusing to tag HEAD"),
        "{output:?}"
    );
}

#[test]
fn a_release_commit_off_the_first_parent_history_is_not_tagged() {
    let scratch = repository();
    let dir = scratch.path();
    // The release commit exists, but only on a branch that was merged in: the
    // default branch's own history never recorded it as a release.
    git(dir, &["switch", "-q", "-c", "side"]);
    release(dir, "chore: release v0.2.0 (#5)");
    git(dir, &["switch", "-q", "main"]);
    git(
        dir,
        &[
            "merge",
            "-q",
            "--no-ff",
            "-m",
            "merge the side branch",
            "side",
        ],
    );

    let output = tag_release(dir);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("first-parent history"),
        "{output:?}"
    );
}

#[test]
fn an_already_tagged_version_is_left_alone() {
    let scratch = repository();
    let dir = scratch.path();
    release(dir, "chore: release v0.2.0 (#5)");
    git(dir, &["tag", "v0.2.0"]);

    let output = tag_release(dir);
    assert!(output.status.success(), "{output:?}");
    assert!(
        stdout(&output).contains("v0.2.0 is already tagged"),
        "{output:?}"
    );
}

/// Answers the two calls the script makes. A release is a file in `releases/`;
/// `fail-create` fails the next creation, and `fail-read` every question.
const GH: &str = r#"#!/bin/sh
set -eu
case "$1 $2" in
  "api repos/o/r/releases/tags/"*)
    tag=${2##*/}
    if [ -e "$GH_STATE/fail-read" ]; then echo "gh: Server Error (HTTP 502)" >&2; exit 1; fi
    if [ -e "$GH_STATE/releases/$tag" ]; then echo "{}"; exit 0; fi
    echo "gh: Not Found (HTTP 404)" >&2
    exit 1
    ;;
  "release create")
    if [ -e "$GH_STATE/fail-create" ]; then rm "$GH_STATE/fail-create"; exit 1; fi
    if [ -e "$GH_STATE/releases/$3" ]; then echo "already_exists" >&2; exit 1; fi
    cat > "$GH_STATE/releases/$3"
    ;;
  *) echo "unexpected gh $*" >&2; exit 2 ;;
esac
"#;

/// A released-to-be repository with a bare `origin` and the stand-in `gh`.
struct Remote {
    scratch: tempfile::TempDir,
    /// The `origin`, the `gh` state and the job's output file.
    outside: tempfile::TempDir,
    release_commit: String,
}

impl Remote {
    fn new() -> Self {
        let scratch = repository();
        let dir = scratch.path();
        let release_commit = release(dir, "chore: release v0.2.0 (#5)");
        let outside = tempfile::tempdir().expect("scratch space");
        let origin = outside.path().join("origin.git");
        git(
            outside.path(),
            &["init", "-q", "--bare", "-b", "main", "origin.git"],
        );
        git(
            dir,
            &["remote", "add", "origin", origin.to_str().expect("utf-8")],
        );
        git(dir, &["push", "-q", "origin", "main"]);
        std::fs::create_dir_all(outside.path().join("state/releases")).expect("dirs");
        write(outside.path(), "bin/gh", GH);
        let gh = outside.path().join("bin/gh");
        let mut permissions = std::fs::metadata(&gh).expect("written").permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        std::fs::set_permissions(&gh, permissions).expect("executable");
        Remote {
            scratch,
            outside,
            release_commit,
        }
    }

    fn dir(&self) -> &Path {
        self.scratch.path()
    }

    fn state(&self, name: &str) -> std::path::PathBuf {
        self.outside.path().join("state").join(name)
    }

    /// One run of the tag job: its result, and what it reported released.
    fn run(&self) -> (Output, String) {
        let github_output = self.outside.path().join("output");
        std::fs::write(&github_output, "").expect("a fresh output file");
        let path = format!(
            "{}:{}",
            self.outside.path().join("bin").display(),
            std::env::var("PATH").expect("a search path")
        );
        let output = Command::new("sh")
            .arg("scripts/tag-release.sh")
            .current_dir(self.dir())
            .env_remove("TAG_RELEASE_DRY_RUN")
            .env("PATH", path)
            .env("GH_TOKEN", "stand-in")
            .env("GH_STATE", self.outside.path().join("state"))
            .env("GITHUB_REPOSITORY", "o/r")
            .env("GITHUB_OUTPUT", &github_output)
            .env("RELEASE_BOT_NAME", "t")
            .env("RELEASE_BOT_EMAIL", "t@example.com")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .output()
            .expect("the script runs");
        let reported = std::fs::read_to_string(github_output).expect("readable");
        (output, reported.trim().to_owned())
    }

    fn remote_tag(&self) -> String {
        git(
            &self.outside.path().join("origin.git"),
            &["rev-parse", "v0.2.0^{commit}"],
        )
    }

    fn notes(&self) -> String {
        std::fs::read_to_string(self.state("releases/v0.2.0")).expect("a release was created")
    }
}

const RELEASED: &str = "released=v0.2.0";

#[test]
fn a_release_is_tagged_created_and_reported() {
    let remote = Remote::new();
    let (output, reported) = remote.run();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(reported, RELEASED);
    assert_eq!(remote.remote_tag(), remote.release_commit);
    assert!(remote.notes().contains("the released change (#4)"));
}

/// The tag push succeeds and the release does not: the next run, even after
/// later commits have landed, creates the release on that tag and reports it.
#[test]
fn a_retry_creates_the_release_a_pushed_tag_is_missing() {
    for later_commit in [false, true] {
        let remote = Remote::new();
        std::fs::write(remote.state("fail-create"), "").expect("armed");
        let (output, reported) = remote.run();
        assert!(!output.status.success(), "{output:?}");
        assert_eq!(reported, "", "nothing is published yet");
        assert_eq!(remote.remote_tag(), remote.release_commit);
        // A fresh runner holds only what the remote does.
        git(remote.dir(), &["tag", "-d", "v0.2.0"]);
        if later_commit {
            write(remote.dir(), "src.txt", "a later fix\n");
            git(remote.dir(), &["add", "-A"]);
            git(
                remote.dir(),
                &["commit", "-q", "-m", "fix: a later fix (#6)"],
            );
        }

        let (output, reported) = remote.run();
        assert!(output.status.success(), "{output:?}");
        assert_eq!(reported, RELEASED);
        assert_eq!(remote.remote_tag(), remote.release_commit);
        assert!(remote.notes().contains("the released change (#4)"));
    }
}

/// A tag made locally and never pushed is not a release.
#[test]
fn a_tag_that_was_never_pushed_is_pushed_by_the_retry() {
    let remote = Remote::new();
    git(remote.dir(), &["tag", "v0.2.0", "HEAD~1"]);
    let (output, reported) = remote.run();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(reported, RELEASED);
    assert_eq!(remote.remote_tag(), remote.release_commit);
}

/// A release that exists is left alone. A run of the release commit itself
/// reports it again, so a lost answer still publishes; a later commit's run
/// does not.
#[test]
fn a_finished_release_is_reported_only_by_its_own_commits_run() {
    let remote = Remote::new();
    assert!(remote.run().0.status.success());
    let notes = remote.notes();

    let (output, reported) = remote.run();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(reported, RELEASED);

    write(remote.dir(), "src.txt", "a later fix\n");
    git(remote.dir(), &["add", "-A"]);
    git(
        remote.dir(),
        &["commit", "-q", "-m", "fix: a later fix (#6)"],
    );
    let (output, reported) = remote.run();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(reported, "");
    assert_eq!(remote.notes(), notes);
}

#[test]
fn an_unanswered_question_about_the_release_fails_the_run() {
    let remote = Remote::new();
    assert!(remote.run().0.status.success());
    std::fs::write(remote.state("fail-read"), "").expect("armed");
    let (output, reported) = remote.run();
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(reported, "");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cannot tell whether v0.2.0"),
        "{output:?}"
    );
}

#[test]
fn an_unreadable_remote_fails_the_run() {
    let remote = Remote::new();
    git(
        remote.dir(),
        &["remote", "set-url", "origin", "/nonexistent"],
    );
    let (output, reported) = remote.run();
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(reported, "");
    assert!(!remote.state("releases/v0.2.0").exists());
}

/// A pushed tag somewhere other than the release commit is never released.
#[test]
fn a_misplaced_tag_is_not_released() {
    let remote = Remote::new();
    git(remote.dir(), &["tag", "v0.2.0", "HEAD~1"]);
    git(remote.dir(), &["push", "-q", "origin", "v0.2.0"]);
    let (output, reported) = remote.run();
    assert!(!output.status.success(), "{output:?}");
    assert_eq!(reported, "");
    assert!(!remote.state("releases/v0.2.0").exists());
}
