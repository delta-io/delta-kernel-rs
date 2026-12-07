//! Original object observations and Parquet metadata for selected live and removed references.

pub(super) mod dv;
pub(in crate::lint) mod footer;
pub(in crate::lint) mod schema;

use std::collections::BTreeMap;

use delta_kernel::Engine;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use delta_kernel::engine::plans::PlanBasedEngine;
use delta_kernel::plans::{IoOperation, Operation, PlanResult};
use url::Url;

use crate::lint::artifacts::replay::State;
use crate::lint::metadata::Node;
use crate::lint::report::Builder;
use crate::lint::rules::RuleRun;
use crate::lint::{Disposition, ExecutionError, Subject};

struct Reference<'a> {
    action: &'a Node,
    path: Node,
    live: bool,
    data: bool,
}

pub(super) fn inspect(
    state: Option<&State>,
    io: Option<(&PlanBasedEngine, &Url)>,
    builder: &mut Builder,
) -> Vec<ExecutionError> {
    if !builder.report.config().content {
        return Vec::new();
    }
    let version = builder.report.scope().selected_version;
    let Some(state) = state else {
        {
            let mut run = run(builder, "content.file.physical");
            run.block(
                Subject::Commit,
                &[],
                "selected replay target was not advanced",
            );
            run.finish_commit();
        }
        for id in [
            "content.dv.bytes",
            "content.dv.cardinality",
            "content.dv.bounds",
        ] {
            let mut run = run(builder, id);
            run.block(
                Subject::Commit,
                &[],
                "selected DV population is unavailable",
            );
            run.finish_commit();
        }
        return Vec::new();
    };
    let canonical = builder.canonical.clone();
    let mut errors = Vec::new();
    let mut objects = Objects::new();
    let mut physical_rows = BTreeMap::new();
    let mut bitmaps = BTreeMap::new();
    for (live, nodes) in [(true, &state.files), (false, &state.removes)] {
        for node in nodes.values() {
            let descriptor = node.field("deletionVector");
            if !descriptor.absent()
                && !descriptor.null()
                && descriptor.field("storageType").string() == Some("i")
            {
                let decoded = dv::inline(&descriptor, &mut run(builder, "content.dv.bytes"));
                bitmaps.insert(node.subject.clone(), decoded);
            }
            let path = node.field("path");
            let Some((_, root)) = io else {
                block(
                    builder,
                    &path,
                    "original object I/O is unavailable for this reference",
                );
                continue;
            };
            let Some(text) = path.string() else {
                block(builder, &path, "file path is not uniquely readable");
                continue;
            };
            match resolve(root, text) {
                Ok(url) => observe_object(
                    &mut objects,
                    url,
                    Reference {
                        action: node,
                        path,
                        live,
                        data: true,
                    },
                ),
                Err(reason) => block(builder, &path, &reason),
            }
            let dv = node.field("deletionVector");
            if dv.absent() || dv.null() {
                continue;
            }
            let path = dv.field("pathOrInlineDv");
            match dv_url(&dv, root) {
                Ok(Some(url)) => observe_object(
                    &mut objects,
                    url,
                    Reference {
                        action: node,
                        path,
                        live,
                        data: false,
                    },
                ),
                Ok(None) => {}
                Err(reason) => block(builder, &dv, &reason),
            }
        }
    }
    if !state.files_closed || !state.removes_closed || state.version != Some(version) {
        for id in [
            "content.file.physical",
            "content.dv.bytes",
            "content.dv.cardinality",
            "content.dv.bounds",
        ] {
            let mut run = run(builder, id);
            run.block(
                Subject::Commit,
                &[],
                "selected file-reference enumeration is incomplete",
            );
        }
    }
    let before = io
        .filter(|_| !objects.is_empty())
        .and_then(|(engine, root)| log_identity(engine, root, &mut errors));
    let mut missing = Vec::new();
    if let Some((engine, _)) = io {
        for (_, (url, refs)) in objects {
            let read = crate::lint::acquire::read_one_classified(engine, &url);
            let complete = read.errors.is_empty();
            errors.extend(read.errors);
            if read.missing.is_some() && complete {
                missing.push((url, refs));
                continue;
            }
            let Some(bytes) = read.bytes else {
                for reference in &refs {
                    block(builder, &reference.path, "object read is unavailable");
                }
                continue;
            };
            let mut ranges = dv::Ranges::new();
            for reference in refs.iter().filter(|reference| !reference.data) {
                let descriptor = reference.action.field("deletionVector");
                let decoded = dv::external(
                    &descriptor,
                    &bytes,
                    &url,
                    &mut ranges,
                    &mut run(builder, "content.dv.bytes"),
                );
                bitmaps.insert(reference.action.subject.clone(), decoded);
            }
            let length = bytes.len() as u64;
            let footer = refs
                .iter()
                .any(|reference| reference.data)
                .then(|| footer::Footer::read(bytes, &url));
            let rows = if let Some(footer) = &footer {
                builder.sources.extend(footer.sources.clone());
                let mut run = run(builder, "content.file.physical");
                footer.check(&mut run)
            } else {
                None
            };
            let qualified_rows = rows.filter(|rows| {
                footer
                    .as_ref()
                    .and_then(|footer| footer.metadata.as_ref())
                    .is_some_and(|metadata| {
                        metadata.row_groups().iter().try_fold(0_u64, |sum, group| {
                            u64::try_from(group.num_rows())
                                .ok()
                                .and_then(|rows| sum.checked_add(rows))
                        }) == Some(*rows)
                    })
            });
            for reference in refs {
                let mut run = run(builder, "content.file.physical");
                if reference.data {
                    if let (Some(rows), Some(footer)) = (qualified_rows, &footer) {
                        physical_rows.insert(
                            reference.action.subject.clone(),
                            (rows, footer.origin.clone()),
                        );
                    }
                    let frame = crate::lint::visit::physical::PhysicalFrame::observed(
                        reference.action,
                        reference.live,
                        &canonical,
                        length,
                        footer.as_ref(),
                    );
                    if let Some(check) = crate::lint::rules::physical_check("content.file.physical")
                    {
                        check.check(&frame, &mut run);
                    }
                }
                if complete {
                    reference.path.evaluated(&mut run);
                } else {
                    reference.path.block(
                        &mut run,
                        "object read returned partial bytes and operational failures",
                    );
                }
            }
        }
    }
    let after = io
        .filter(|_| before.is_some())
        .and_then(|(engine, root)| log_identity(engine, root, &mut errors));
    let current = before
        .as_ref()
        .zip(after.as_ref())
        .is_some_and(|(before, after)| {
            before == after
                && before
                    .iter()
                    .filter_map(|(url, _, _)| commit_version(url))
                    .max()
                    == Some(version)
        })
        && state.files_closed
        && state.version == Some(version);
    for (url, refs) in missing {
        for reference in refs {
            let frame = crate::lint::visit::physical::PhysicalFrame::missing(
                reference.action,
                &reference.path,
                reference.live,
                current,
                &url,
                &canonical,
            );
            for id in [
                "content.file.physical",
                "content.file.live",
                "content.file.missing",
            ] {
                check(id, &frame, builder);
            }
        }
    }
    for (live, nodes) in [(true, &state.files), (false, &state.removes)] {
        for node in nodes.values() {
            let descriptor = node.field("deletionVector");
            if descriptor.absent() || descriptor.null() {
                continue;
            }
            let frame = crate::lint::visit::physical::PhysicalFrame::deletion_vector(
                node,
                live,
                &canonical,
                bitmaps.get(&node.subject),
                physical_rows.get(&node.subject),
            );
            for id in [
                "content.dv.bytes",
                "content.dv.cardinality",
                "content.dv.bounds",
            ] {
                check(id, &frame, builder);
            }
        }
    }
    finish(builder);
    errors
}

pub(super) fn unavailable(commit: &crate::lint::actions::CommitView<'_>, builder: &mut Builder) {
    if !builder.report.config().content {
        return;
    }
    let canonical = builder.canonical.clone();
    for action in commit
        .actions
        .iter()
        .filter(|action| matches!(action.name.as_str(), "add" | "remove"))
    {
        block(
            builder,
            &action.node.field("path"),
            "native input supplies no original object I/O",
        );
        let descriptor = action.node.field("deletionVector");
        if !descriptor.absent() && !descriptor.null() {
            if descriptor.field("storageType").string() == Some("i") {
                let decoded = dv::inline(&descriptor, &mut run(builder, "content.dv.bytes"));
                let frame = crate::lint::visit::physical::PhysicalFrame::deletion_vector(
                    &action.node,
                    action.name == "add",
                    &canonical,
                    Some(&decoded),
                    None,
                );
                for id in ["content.dv.cardinality", "content.dv.bounds"] {
                    check(id, &frame, builder);
                }
            } else {
                for id in [
                    "content.dv.bytes",
                    "content.dv.cardinality",
                    "content.dv.bounds",
                ] {
                    descriptor.block(
                        &mut run(builder, id),
                        "native input supplies no original DV object I/O",
                    );
                }
            }
        }
    }
    if commit.version > 0 || !commit.closed {
        for id in [
            "content.file.physical",
            "content.dv.bytes",
            "content.dv.cardinality",
            "content.dv.bounds",
        ] {
            run(builder, id).block(
                Subject::Commit,
                &[],
                "native input supplies no preceding file-reference population",
            );
        }
    }
    finish(builder);
}

fn check(
    id: &'static str,
    frame: &crate::lint::visit::physical::PhysicalFrame<'_>,
    builder: &mut Builder,
) {
    if let Some(check) = crate::lint::rules::physical_check(id) {
        check.check(frame, &mut run(builder, id));
    }
}

fn run<'a>(builder: &'a mut Builder, id: &'static str) -> RuleRun<'a> {
    RuleRun {
        builder,
        id,
        closed: true,
    }
}

fn block(builder: &mut Builder, node: &Node, reason: &str) {
    node.block(&mut run(builder, "content.file.physical"), reason);
}

fn resolve(root: &Url, path: &str) -> Result<Url, String> {
    let url = root.join(path).map_err(|error| error.to_string())?;
    if url.cannot_be_a_base()
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err(
            "file reference has unsupported credentials, query, fragment, or URL form".into(),
        );
    }
    Ok(url)
}

fn dv_url(dv: &Node, root: &Url) -> Result<Option<Url>, String> {
    let storage = dv.field("storageType");
    if storage.string() == Some("i") {
        return Ok(None);
    }
    let storage = storage
        .string()
        .ok_or("unavailable DV storage type")?
        .parse()
        .map_err(|error: delta_kernel::KernelError| error.to_string())?;
    let path = dv.field("pathOrInlineDv");
    let descriptor = DeletionVectorDescriptor::try_new(
        storage,
        path.string().ok_or("unavailable external DV path")?,
        None,
        0,
        0,
    )
    .map_err(|error| error.to_string())?;
    descriptor
        .absolute_path(root)
        .map_err(|error| error.to_string())?
        .map(|url| resolve(root, url.as_str()))
        .transpose()
}

type LogIdentity = Vec<(Url, u64, i64)>;

fn log_identity(
    engine: &PlanBasedEngine,
    root: &Url,
    errors: &mut Vec<ExecutionError>,
) -> Option<LogIdentity> {
    let root = root.join("_delta_log/").ok()?;
    let result = engine
        .require_plan_executor()
        .and_then(|executor| {
            executor.execute_op(Operation::IoOperation(IoOperation::file_listing(
                root.clone(),
                None,
            )))
        })
        .and_then(PlanResult::into_file_meta);
    let error = |message: String| ExecutionError {
        operation: "physical head listing".into(),
        source: Some(root.to_string()),
        message,
    };
    let mut files = Vec::new();
    let mut complete = true;
    match result {
        Ok(stream) => {
            for entry in stream {
                match entry {
                    Ok(file) => {
                        if file.location.query().is_none()
                            && file.location.fragment().is_none()
                            && file.location.join(".").ok().as_ref() == Some(&root)
                            && commit_version(&file.location).is_some()
                        {
                            files.push((file.location, file.size, file.last_modified));
                        }
                    }
                    Err(failure) => {
                        errors.push(error(failure.to_string()));
                        complete = false;
                    }
                }
            }
        }
        Err(failure) => {
            errors.push(error(failure.to_string()));
            complete = false;
        }
    }
    files.sort();
    files.dedup();
    complete.then_some(files)
}

fn commit_version(url: &Url) -> Option<u64> {
    let filename = url.path_segments()?.next_back()?;
    let decoded = percent_encoding::percent_decode_str(filename)
        .decode_utf8()
        .ok()?;
    let name = decoded.strip_suffix(".json")?;
    (name.len() == 20 && name.bytes().all(|b| b.is_ascii_digit()))
        .then(|| name.parse().ok())
        .flatten()
}

fn finish(builder: &mut Builder) {
    for id in [
        "content.dv.bytes",
        "content.dv.cardinality",
        "content.dv.bounds",
        "content.file.physical",
        "content.file.missing",
        "content.file.live",
    ] {
        let mut run = run(builder, id);
        if !run
            .builder
            .report
            .coverage()
            .iter()
            .any(|entry| entry.rule == id && entry.disposition != Disposition::Pending)
        {
            run.finish_subject(Subject::Commit, Disposition::Inapplicable);
        }
        run.finish_commit();
    }
}

type Objects<'a> = BTreeMap<(String, Vec<u8>), (Url, Vec<Reference<'a>>)>;

fn observe_object<'a>(objects: &mut Objects<'a>, url: Url, reference: Reference<'a>) {
    let mut authority = url.clone();
    authority.set_path("/");
    let key = (
        authority.to_string(),
        percent_encoding::percent_decode_str(url.path()).collect(),
    );
    objects
        .entry(key)
        .or_insert_with(|| (url, Vec::new()))
        .1
        .push(reference);
}
