use crate::lint::metadata::{Kind, Node};
use crate::lint::{Fact, Location, Subject};

pub(in crate::lint) use crate::lint::actions::{Action, Commit};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::lint) struct FileKey {
    pub path: String,
    pub dv: Option<(String, String, Option<i64>)>,
}

pub(in crate::lint) fn file_key(node: &Node) -> Option<FileKey> {
    let path = node.field("path").string()?.to_owned();
    let dv = node.field("deletionVector");
    let dv = if absent(&dv) {
        None
    } else {
        let storage = dv.field("storageType").string()?.to_owned();
        let descriptor = dv.field("pathOrInlineDv").string()?.to_owned();
        let offset = dv.field("offset");
        let offset = if absent(&offset) {
            None
        } else {
            Some(offset.integer()?)
        };
        Some((storage, descriptor, offset))
    };
    Some(FileKey { path, dv })
}

/// Whether a path supports literal identity comparison without URI interpretation.
pub(in crate::lint) fn literal_path(path: &str) -> bool {
    !path.starts_with('/')
        && !path.contains(['%', ':', '\\', '?', '#'])
        && !path.chars().any(char::is_whitespace)
        && !path.split('/').any(|part| matches!(part, "" | "." | ".."))
}

pub(in crate::lint) fn absent(node: &Node) -> bool {
    node.absent() || node.null()
}

pub(in crate::lint) fn complete_object(node: &Node) -> bool {
    node.kind(Kind::Object) && node.origins().iter().all(|origin| origin.unique)
}

pub(in crate::lint) fn unavailable(origins: &[Location], reason: &str) -> Node {
    Node {
        fact: Fact::Unavailable {
            reason: reason.into(),
            origins: origins.to_vec(),
        },
        subject: Subject::Commit,
    }
}
