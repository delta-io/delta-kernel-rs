use std::collections::BTreeMap;
use std::io::{Cursor, Read};

use roaring::{RoaringBitmap, RoaringTreemap};
use url::Url;

use crate::lint::metadata::{Kind, Node};
use crate::lint::rules::RuleRun;
use crate::lint::{ByteSpan, Disposition, Fact, Location, Source, SourceId, Subject};

const PORTABLE_MAGIC: u32 = 1681511377;
const NATIVE_MAGIC: u32 = 1681511376;

pub(super) type Bitmap = (u64, Option<u64>);
pub(super) type Ranges = BTreeMap<(usize, usize), (u32, Result<Bitmap, String>)>;

pub(in crate::lint) fn feature_partial(
    prepared: &crate::lint::visit::typed::Prepared<'_>,
    run: &mut RuleRun<'_>,
) {
    let commit = prepared.commit;
    let mut found = false;
    for action in commit
        .actions
        .iter()
        .filter(|action| matches!(action.name.as_str(), "add" | "remove"))
    {
        let dv = action.node.field("deletionVector");
        if dv.absent() || dv.null() {
            continue;
        }
        found = true;
        let canonical = if action.name == "add" {
            prepared
                .adds
                .get(&action.node.subject)
                .is_some_and(Result::is_ok)
        } else {
            prepared
                .removes
                .get(&action.node.subject)
                .is_some_and(Result::is_ok)
        };
        if canonical && prepared.configuration.is_ok() {
            continue;
        }
        if dv.kind(Kind::Object) {
            feature_node(commit.protocol, &dv, run);
        } else {
            dv.block(run, "DV applicability is unresolved");
        }
    }
    if !commit.closed {
        run.block(Subject::Commit, &[], "DV action enumeration is incomplete");
    } else if !found {
        run.finish_subject(Subject::Commit, Disposition::Inapplicable);
    }
}

pub(super) fn inline(dv: &Node, run: &mut RuleRun<'_>) -> Fact<(u64, Option<u64>)> {
    let path = dv.field("pathOrInlineDv");
    let size = dv.field("sizeInBytes");
    let decoded = path
        .string()
        .zip(size.integer())
        .and_then(|(text, size)| usize::try_from(size).ok().map(|size| (text, size)));
    // DBR DeletionVectorDescriptor.EMPTY defines this exact short representation.
    if decoded == Some(("", 0)) {
        let cardinality = dv.field("cardinality");
        let offset = dv.field("offset");
        match (
            cardinality.integer(),
            offset.absent() || offset.null(),
            offset.uncertain(),
        ) {
            (Some(0), true, _) => {
                dv.evaluated(run);
                return Fact::Usable {
                    value: (0, None),
                    origins: path.origins().to_vec(),
                };
            }
            (None, true, _) | (None | Some(0), _, true) => {
                let prerequisite = if cardinality.integer().is_none() {
                    cardinality
                } else {
                    offset
                };
                let reason = "empty inline DV prerequisites are unresolved";
                prerequisite.block(run, reason);
                return Fact::Unavailable {
                    reason: reason.into(),
                    origins: prerequisite.origins().to_vec(),
                };
            }
            _ => {}
        }
    }
    let mut native = false;
    let result = match decoded {
        Some((text, size)) => z85::decode(text)
            .map_err(|error| format!("invalid Z85 DV: {error}"))
            .and_then(|bytes| {
                if Some(bytes.len()) != size.checked_next_multiple_of(4) || size > bytes.len() {
                    return Err("inline decoded length disagrees with sizeInBytes".into());
                }
                if bytes.starts_with(&NATIVE_MAGIC.to_le_bytes()) {
                    native = true;
                    return Err("native DV serialization is unsupported".into());
                }
                decode(&bytes[..size])
            }),
        None => {
            dv.block(run, "inline DV path or length is unavailable");
            return Fact::Unavailable {
                reason: "inline DV path or length is unavailable".into(),
                origins: dv.origins().to_vec(),
            };
        }
    };
    match result {
        Ok(value) => {
            dv.evaluated(run);
            Fact::Usable {
                value,
                origins: path.origins().to_vec(),
            }
        }
        Err(reason) => {
            if native {
                path.block(run, "native DV serialization is unsupported");
            } else {
                path.violation(
                    run,
                    "valid portable inline deletion vector bytes",
                    reason.clone(),
                );
            }
            Fact::Unavailable {
                reason,
                origins: path.origins().to_vec(),
            }
        }
    }
}

pub(super) fn external(
    dv: &Node,
    bytes: &[u8],
    url: &Url,
    cache: &mut Ranges,
    run: &mut RuleRun<'_>,
) -> Fact<Bitmap> {
    let mut origins = dv.origins().to_vec();
    if !bytes.is_empty() {
        origins.push(fragment(bytes, 0, 1, url, run));
    }
    let unavailable = |reason: &str, origins: Vec<Location>| Fact::Unavailable {
        reason: reason.into(),
        origins,
    };
    if bytes.starts_with(b"PFA1") {
        dv.block(run, "Puffin DV framing requires unsupported blob metadata");
        return unavailable("unsupported Puffin framing", origins);
    }
    if bytes.first().is_some_and(|version| *version > 1) {
        dv.block(run, "external DV file version is unsupported");
        return unavailable("unsupported external DV file version", origins);
    }
    if bytes.first() != Some(&1) {
        run.violation(
            dv.subject.clone(),
            &origins,
            "Delta DV file format version 1",
            format!("observed version {:?}", bytes.first()),
        );
    }
    let offset = dv.field("offset");
    let start = if offset.absent() || offset.null() {
        Some(0)
    } else {
        offset.integer().and_then(|n| usize::try_from(n).ok())
    };
    let Some(start) = start else {
        offset.block(run, "DV byte offset is unavailable");
        return unavailable("DV byte offset is unavailable", origins);
    };
    let Some(size_end) = start.checked_add(4).filter(|end| *end <= bytes.len()) else {
        dv.violation(
            run,
            "DV length prefix fits in the original object",
            "range outside object",
        );
        return unavailable("DV length prefix is outside the object", origins);
    };
    origins.push(fragment(bytes, start, size_end, url, run));
    let prefix = &bytes[start..size_end];
    let length = u32::from_be_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as usize;
    let size = dv.field("sizeInBytes");
    if let Some(declared) = size.integer().and_then(|n| usize::try_from(n).ok()) {
        if declared != length {
            run.violation(
                size.subject.clone(),
                &origins,
                "descriptor size equals framed payload length",
                format!("declared {declared}; framed {length}"),
            );
        }
    } else {
        size.block(run, "qualified DV payload length is unavailable");
    }
    let end = size_end.checked_add(length);
    let Some((end, crc_end)) = end
        .zip(end.and_then(|end| end.checked_add(4)))
        .filter(|(_, crc_end)| *crc_end <= bytes.len())
    else {
        // Retain only the observed prefix, never a range claimed beyond the acquired object.
        dv.violation(
            run,
            "framed payload and CRC fit in the original object",
            "truncated DV range",
        );
        return unavailable("truncated DV range", origins);
    };
    origins.push(fragment(bytes, size_end, crc_end, url, run));
    let (actual_crc, decoded) = cache.entry((size_end, end)).or_insert_with(|| {
        let payload = &bytes[size_end..end];
        (crc32fast::hash(payload), decode(payload))
    });
    let crc = &bytes[end..crc_end];
    let expected_crc = u32::from_be_bytes([crc[0], crc[1], crc[2], crc[3]]);
    if *actual_crc != expected_crc {
        run.violation(
            dv.subject.clone(),
            &origins,
            "DV payload CRC matches stored checksum",
            format!("stored {expected_crc:08x}; computed {actual_crc:08x}"),
        );
    }
    match decoded {
        Ok(value) => {
            dv.evaluated(run);
            Fact::Usable {
                value: *value,
                origins,
            }
        }
        Err(reason) => {
            if bytes[size_end..end].starts_with(&NATIVE_MAGIC.to_le_bytes()) {
                dv.block(run, "native DV serialization is unsupported");
            } else {
                run.violation(
                    dv.subject.clone(),
                    &origins,
                    "valid portable DV payload",
                    reason.clone(),
                );
            }
            unavailable(reason, origins)
        }
    }
}

fn decode(bytes: &[u8]) -> Result<(u64, Option<u64>), String> {
    let mut cursor = Cursor::new(bytes);
    let mut magic = [0; 4];
    cursor
        .read_exact(&mut magic)
        .map_err(|error| error.to_string())?;
    if u32::from_le_bytes(magic) != PORTABLE_MAGIC {
        return Err("invalid portable DV magic".into());
    }
    let mut count = [0; 8];
    cursor
        .read_exact(&mut count)
        .map_err(|error| error.to_string())?;
    let count = u64::from_le_bytes(count);
    let mut bitmaps = Vec::new();
    let mut previous = None;
    for _ in 0..count {
        let mut key = [0; 4];
        cursor
            .read_exact(&mut key)
            .map_err(|error| error.to_string())?;
        let key = u32::from_le_bytes(key);
        if key > i32::MAX as u32 || previous.is_some_and(|previous| key <= previous) {
            return Err("DV bucket keys must be increasing nonnegative signed integers".into());
        }
        previous = Some(key);
        let bitmap = RoaringBitmap::deserialize_from(&mut cursor)
            .map_err(|error| format!("invalid portable DV bitmap: {error}"))?;
        bitmaps.push((key, bitmap));
    }
    if cursor.position() != bytes.len() as u64 {
        return Err("trailing bytes after the portable DV bitmap".into());
    }
    let bitmap = RoaringTreemap::from_bitmaps(bitmaps);
    Ok((bitmap.len(), bitmap.max()))
}

fn feature_node(protocol: &Node, dv: &Node, run: &mut RuleRun<'_>) {
    for (version, minimum, features) in [
        ("minReaderVersion", 3, "readerFeatures"),
        ("minWriterVersion", 7, "writerFeatures"),
    ] {
        let version = protocol.field(version);
        let list = protocol.field(features);
        if let Some(value) = version.integer() {
            if value < minimum {
                dv.violation(run, "protocol supports deletion vectors", value.to_string());
            }
        } else {
            version.block(run, "DV protocol version is unavailable");
        }
        if list.kind(Kind::Array) {
            let elements = list.elements();
            if !elements
                .iter()
                .any(|item| item.string() == Some("deletionVectors"))
            {
                if elements.iter().all(|item| item.string().is_some()) {
                    dv.violation(run, "reader and writer advertise deletionVectors", features);
                } else {
                    list.block(run, "DV feature membership is unresolved");
                }
            }
        } else {
            list.block(run, "DV feature list is unavailable");
        }
    }
    dv.evaluated(run);
}

fn fragment(bytes: &[u8], start: usize, end: usize, url: &Url, run: &mut RuleRun<'_>) -> Location {
    let id = SourceId {
        version: 0,
        source: url.to_string(),
        occurrence: 0,
        first_line: 0,
        byte_offset: start,
    };
    if let Some(source) = run
        .builder
        .sources
        .iter_mut()
        .find(|source| source.id == id)
    {
        if source.bytes.len() < end - start {
            source.bytes = bytes[start..end].to_vec();
        }
    } else {
        run.builder.sources.push(Source {
            id: id.clone(),
            bytes: bytes[start..end].to_vec(),
        });
    }
    Location {
        source: id,
        path: Vec::new(),
        unique: true,
        span: Some(ByteSpan {
            start: 0,
            end: end - start,
        }),
    }
}
