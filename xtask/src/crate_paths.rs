//! Check Rust paths without expanding macros or depending on enabled Cargo features.

use std::path::Path;
use std::process::Command;
use std::str::FromStr;

use anyhow::{Context, bail, ensure};
use proc_macro2::{LineColumn, Spacing, TokenStream, TokenTree};
use syn::Item;
use syn::visit::{self, Visit};

/// Check tracked and unignored Rust files, including files outside the root workspace.
pub(crate) fn check(root: &Path) -> anyhow::Result<()> {
    let output = Command::new("git")
        .args([
            "ls-files",
            "--cached",
            "--others",
            "--exclude-standard",
            "-z",
            "--",
            "*.rs",
        ])
        .current_dir(root)
        .output()
        .context("listing Rust files")?;
    ensure!(output.status.success(), "git ls-files failed");

    let paths = std::str::from_utf8(&output.stdout).context("non-UTF-8 file name")?;
    let mut violations = 0;
    for path in paths.split('\0').filter(|path| !path.is_empty()) {
        let file = root.join(path);
        // A tracked file may have been deleted in the worktree.
        if !file.exists() {
            continue;
        }
        let source = std::fs::read_to_string(&file).with_context(|| format!("reading {path}"))?;
        for location in find_violations(&source).with_context(|| format!("parsing {path}"))? {
            eprintln!(
                "{path}:{}:{}: import this crate path at module scope",
                location.line,
                location.column + 1
            );
            violations += 1;
        }
    }
    if violations != 0 {
        bail!("found {violations} crate paths outside module-level imports");
    }
    Ok(())
}

type Location = (usize, usize);

fn location(pos: LineColumn) -> Location {
    (pos.line, pos.column)
}

/// The import itself is exempt; attributes attached to it are not.
fn import_ranges(items: &[Item], ranges: &mut Vec<(Location, Location)>) {
    for item in items {
        if let Item::Use(item) = item {
            ranges.push((
                location(item.use_token.span.start()),
                location(item.semi_token.span.end()),
            ));
        }
    }
}

struct Modules<'a>(&'a mut Vec<(Location, Location)>);

impl<'ast> Visit<'ast> for Modules<'_> {
    fn visit_item_mod(&mut self, item: &'ast syn::ItemMod) {
        if let Some((_, items)) = &item.content {
            import_ranges(items, self.0);
        }
        visit::visit_item_mod(self, item);
    }
}

fn find_violations(source: &str) -> anyhow::Result<Vec<LineColumn>> {
    let file = syn::parse_file(source).map_err(|error| anyhow::anyhow!("{error}"))?;
    let mut imports = Vec::new();
    import_ranges(&file.items, &mut imports);
    Modules(&mut imports).visit_file(&file);
    let tokens = TokenStream::from_str(source).map_err(|error| anyhow::anyhow!("{error}"))?;
    let mut violations = Vec::new();
    inspect(tokens, &imports, &mut violations);
    Ok(violations)
}

fn inspect(
    tokens: TokenStream,
    imports: &[(Location, Location)],
    violations: &mut Vec<LineColumn>,
) {
    let tokens: Vec<_> = tokens.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
        if let TokenTree::Group(group) = token {
            inspect(group.stream(), imports, violations);
        }
        let TokenTree::Ident(ident) = token else {
            continue;
        };
        if ident != "crate"
            || matches!(index.checked_sub(1).and_then(|i| tokens.get(i)), Some(TokenTree::Punct(p)) if p.as_char() == '$')
        {
            continue;
        }
        let is_separator = matches!(tokens.get(index + 1), Some(TokenTree::Punct(p)) if p.as_char() == ':' && p.spacing() == Spacing::Joint)
            && matches!(tokens.get(index + 2), Some(TokenTree::Punct(p)) if p.as_char() == ':');
        let position = ident.span().start();
        if is_separator
            && !imports
                .iter()
                .any(|(start, end)| *start <= location(position) && location(position) < *end)
        {
            violations.push(position);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::process::Command;

    use tempfile::tempdir;

    use super::{check, find_violations};

    fn lines(source: &str) -> Vec<usize> {
        find_violations(source)
            .unwrap()
            .into_iter()
            .map(|location| location.line)
            .collect()
    }

    #[test]
    fn allows_only_module_level_imports() {
        let source = r#"use crate::{one, nested::{two, three}};
mod inner {
    pub(crate) use crate::other::{
        thing,
    };
    fn example() {
        use crate::local;
        let _: crate::Type = crate::make();
        match x { crate::Variant => (), _ => () }
    }
}
"#;
        assert_eq!(lines(source), [7, 8, 8, 9]);
    }

    #[test]
    fn checks_macro_inputs_and_preserves_hygiene() {
        let source = r#"#[values(crate::expressions::column_name!("x"))]
fn example() { some_macro!(crate::thing(), [$crate::item]); }
macro_rules! good { () => { $crate::path() } }
macro_rules! bad { () => { crate::path() } }
"#;
        assert_eq!(lines(source), [1, 2, 4]);
    }

    #[test]
    fn ignores_comments_literals_and_other_roots() {
        let source = r##"// crate::comment
/// crate::doc
fn example() {
    let _ = "crate::string";
    let _ = r#"crate::raw"#;
    let _ = b"crate::bytes";
    let _ = std::path::Path::new(".");
    dependency::module::thing();
}
"##;
        assert!(lines(source).is_empty());
    }

    #[test]
    fn checks_attributes_on_imports() {
        let source = "#[cfg_attr(crate::condition, allow(dead_code))]\nuse crate::item;\n";
        assert_eq!(lines(source), [1]);
    }

    #[test]
    fn allows_imports_in_modules_nested_inside_blocks() {
        assert!(lines("fn f() { mod inner { use crate::item; } }").is_empty());
    }

    #[test]
    fn checks_tracked_and_unignored_files() {
        // GIVEN: A repository with a tracked file and an ignored invalid file.
        let dir = tempdir().unwrap();
        assert!(
            Command::new("git")
                .args(["init", "-q"])
                .current_dir(dir.path())
                .status()
                .unwrap()
                .success()
        );
        fs::write(dir.path().join(".gitignore"), "ignored.rs\n").unwrap();
        fs::write(dir.path().join("tracked.rs"), "use crate::item;\n").unwrap();
        assert!(
            Command::new("git")
                .args(["add", "tracked.rs"])
                .current_dir(dir.path())
                .status()
                .unwrap()
                .success()
        );
        fs::write(dir.path().join("ignored.rs"), "fn f() { crate::bad(); }\n").unwrap();
        assert!(check(dir.path()).is_ok());

        // WHEN: An untracked Rust file contains a prohibited path.
        fs::write(dir.path().join("new.rs"), "fn f() { crate::bad(); }\n").unwrap();

        // THEN: The check fails until that path is removed, and tolerates tracked deletions.
        assert!(check(dir.path()).is_err());
        fs::write(dir.path().join("new.rs"), "fn f() {}\n").unwrap();
        fs::remove_file(dir.path().join("tracked.rs")).unwrap();
        assert!(check(dir.path()).is_ok());
    }

    #[test]
    fn invalid_rust_fails_closed() {
        assert!(find_violations("fn broken( {").is_err());
    }
}
