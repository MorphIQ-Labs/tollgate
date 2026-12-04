//! Documentation names no version of a workspace crate.
//!
//! The crates release together at a version no document can follow: the
//! install snippets said `"0.30"` for six releases, so a reader who copied
//! one got a series without the current API. `cargo add` resolves the latest,
//! so the documents say that and a version is never written down to go stale.
use std::{fs, path::Path};

/// Lines that declare a dependency on a workspace crate with a version, such as
/// `tollgate-core = "0.30"` or `tollgate-store = { version = "0.30" }`.
fn pinned_dependencies(document: &str) -> Vec<(usize, &str)> {
    document
        .lines()
        .enumerate()
        .filter(|(_, line)| {
            let line = line.trim_start();
            let Some(rest) = line.strip_prefix("tollgate-") else {
                return false;
            };
            let name_end = rest
                .find(|c: char| !(c.is_ascii_lowercase() || c == '-'))
                .unwrap_or(rest.len());
            let after = rest[name_end..].trim_start();
            after.strip_prefix('=').is_some_and(|value| {
                let value = value.trim_start();
                value.starts_with('"') || (value.starts_with('{') && value.contains("version"))
            })
        })
        .map(|(index, line)| (index + 1, line))
        .collect()
}

fn markdown_files(root: &Path) -> Vec<std::path::PathBuf> {
    let mut found = vec![root.join("README.md")];
    for directory in [root.join("docs")] {
        for entry in fs::read_dir(directory).expect("docs directory") {
            let path = entry.expect("entry").path();
            if path.extension().is_some_and(|extension| extension == "md") {
                found.push(path);
            }
        }
    }
    for entry in fs::read_dir(root.join("crates")).expect("crates directory") {
        let readme = entry.expect("entry").path().join("README.md");
        if readme.is_file() {
            found.push(readme);
        }
    }
    found.sort();
    found
}

#[test]
fn no_document_pins_a_workspace_crate_to_a_version() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut pinned = Vec::new();
    for path in markdown_files(&root) {
        let document = fs::read_to_string(&path).expect("readable document");
        for (line, text) in pinned_dependencies(&document) {
            pinned.push(format!("{}:{line}: {text}", path.display()));
        }
    }
    assert!(
        pinned.is_empty(),
        "a document pins a crate version; say `cargo add` instead:\n{}",
        pinned.join("\n")
    );
}

#[test]
fn a_version_requirement_is_found_in_either_form() {
    let document = "\
```toml
tollgate-core = \"0.30\"
  tollgate-store = { version = \"0.30\", features = [\"x\"] }
tollgate-axum = { path = \"../tollgate-axum\" }
jiff = \"0.2\"
```
cargo add tollgate-core
";
    let lines: Vec<usize> = pinned_dependencies(document)
        .into_iter()
        .map(|(line, _)| line)
        .collect();
    assert_eq!(lines, [2, 3]);
}
