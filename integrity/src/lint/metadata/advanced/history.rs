//! Incremental historical context is shared by every metadata terminal on a branch.

mod clocks;
mod columns;
mod commit_info;
mod domains;
mod evolution;
mod identity;
mod mapping;
mod operands;
mod protocol;
mod types;

use super::super::{Kind, Node, property};
use super::History;
use crate::lint::actions::Commit;
use crate::lint::facts::CommitSource;
use crate::lint::visit::typed::Diagnostics;
use crate::lint::{PathSegment, Subject};

#[cfg(test)]
thread_local! {
    static WORK: std::cell::Cell<[usize; 3]> = const { std::cell::Cell::new([0; 3]) };
}

impl History {
    /// Observes the preceding original once before installing the current adjacent endpoints.
    pub(in crate::lint) fn enter(
        &mut self,
        commit: &Commit,
        before_version: Option<u64>,
        before_protocol: &Node,
        before_metadata: &Node,
        before_domains: (&std::collections::BTreeMap<String, Node>, bool),
        source: Option<&CommitSource<'_>>,
    ) {
        #[cfg(test)]
        record_work(0);
        let prior_info = self.event_info.clone();
        self.flush_pending();
        self.event_inventory = std::sync::OnceLock::new();
        self.before_inventory = std::sync::OnceLock::new();
        let adjacent = before_version.map_or(commit.version == 0, |version| {
            version.checked_add(1) == Some(commit.version)
        });
        let missing = || Node {
            subject: Subject::Commit,
            fact: crate::lint::Fact::Unavailable {
                reason: "adjacent BEFORE metadata is unavailable".into(),
                origins: Vec::new(),
            },
        };
        self.before_metadata = Some(if adjacent {
            before_metadata.clone()
        } else {
            missing()
        });
        self.before_protocol = Some(if adjacent {
            before_protocol.clone()
        } else {
            missing()
        });
        if !adjacent {
            self.closed = false;
            self.catalog_closed = false;
            self.mapping_closed = false;
            self.mark_schema_unknown(commit.version);
            self.domain_predecessors_closed = false;
        }
        self.before_domains.clear();
        self.before_domains_closed = adjacent && before_domains.1;
        self.event_domains = commit
            .actions
            .iter()
            .filter(|a| a.name == "domainMetadata")
            .map(|a| a.node.clone())
            .collect();
        if adjacent {
            for key in self
                .event_domains
                .iter()
                .filter_map(|node| node.field("domain").string().map(str::to_owned))
                .chain(["delta.clustering".into(), "delta.rowTracking".into()])
            {
                if let Some(value) = before_domains.0.get(&key) {
                    self.before_domains.insert(key, value.clone());
                }
            }
        }
        self.prior_info = prior_info.filter(|_| adjacent);
        self.prior_clock = self.event_clock.take().filter(|_| adjacent);
        self.event_clock = source.and_then(|source| {
            source.raw.last_modified.map(|clock| {
                Node::clock(
                    clock,
                    source.origins.clone(),
                    Subject::MetadataField(vec![PathSegment::Key(
                        "commit_modification_time".into(),
                    )]),
                )
            })
        });
        self.event_version = Some(commit.version);
        self.event_protocol = Some(commit.protocol.clone());
        self.event_metadata = Some(commit.metadata.clone());
        self.event_info = Some({
            let infos: Vec<_> = commit
                .actions
                .iter()
                .filter(|a| a.name == "commitInfo")
                .collect();
            match infos.as_slice() {
                [info] => info.node.clone(),
                [] => Node {
                    subject: Subject::Commit,
                    fact: crate::lint::Fact::Absent {
                        origins: Vec::new(),
                    },
                },
                _ => Node {
                    subject: Subject::Commit,
                    fact: crate::lint::Fact::Ambiguous {
                        origins: infos
                            .iter()
                            .flat_map(|a| a.node.origins().to_vec())
                            .collect(),
                    },
                },
            }
        });
        self.prepare_info_source(commit, source);
        self.event_closed = commit.closed;
    }

    /// Materializations establish current contents without establishing original-event history.
    pub(in crate::lint) fn barrier(&mut self, version: u64) {
        self.flush_pending();
        self.event_inventory = std::sync::OnceLock::new();
        self.before_inventory = std::sync::OnceLock::new();
        self.closed = false;
        self.catalog_closed = false;
        self.event_raw_info.clear();
        self.event_info_first = None;
        self.mapping_closed = false;
        self.domain_predecessors_closed = false;
        self.before_domains.clear();
        self.before_domains_closed = false;
        self.mark_schema_unknown(version);
        self.event_version = None;
        self.event_metadata = None;
        self.event_protocol = None;
        self.event_info = None;
        self.event_clock = None;
        self.prior_clock = None;
        self.prior_info = None;
        self.before_metadata = None;
        self.before_protocol = None;
    }

    /// Supplies independently qualified mapping maxima from the same adjacent table.
    pub(in crate::lint) fn mapping_maxima(
        &self,
        after: &Node,
        has_metadata: bool,
        mut check: impl FnMut(i64, i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        if self.event_version == Some(0) {
            d.inapplicable_scope();
            return;
        }
        self.original_enumeration(d);
        if !has_metadata {
            d.source_inapplicable(after);
            return;
        }
        let Some(before) = &self.before_metadata else {
            d.source_block(after, "adjacent BEFORE metadata is unavailable");
            return;
        };
        let old_id = before.field("id");
        let new_id = after.field("id");
        if !d.source_usable(&old_id, Kind::String) | !d.source_usable(&new_id, Kind::String) {
            return;
        }
        if old_id.string() != new_id.string() {
            d.source_inapplicable(after);
            return;
        }
        if !d.source_usable(&before.field("configuration"), Kind::Object)
            | !d.source_usable(&after.field("configuration"), Kind::Object)
        {
            return;
        }
        let old = property(before, "delta.columnMapping.maxColumnId");
        let new = property(after, "delta.columnMapping.maxColumnId");
        if old.absent() || new.absent() {
            d.source_inapplicable(after);
            return;
        }
        let Some(old_value) = integer_property(&old, d) else {
            return;
        };
        let Some(new_value) = integer_property(&new, d) else {
            return;
        };
        let related = super::super::related_node(&new, &old);
        d.with_source(&related, |d| check(old_value, new_value, d));
    }
    /// Retains source-population uncertainty without blocking independent typed comparisons.
    pub(in crate::lint) fn original_enumeration(&self, d: &mut Diagnostics<'_, '_>) {
        if !self.event_closed {
            d.gap_here(
                "unclassified or conflicting source records leave metadata \
                obligations unenumerated",
            );
        }
    }

    fn flush_pending(&mut self) {
        if let (Some(version), Some(protocol), Some(metadata), Some(info)) = (
            self.event_version.take(),
            self.event_protocol.take(),
            self.event_metadata.take(),
            self.event_info.take(),
        ) {
            #[cfg(test)]
            record_work(1);
            self.domain_predecessors_closed &= self.event_closed;
            for node in self.event_domains.drain(..) {
                let key = node.field("domain");
                if node.kind(Kind::Object)
                    && node.origins().iter().all(|origin| origin.unique)
                    && let Some(value) = key.string()
                {
                    self.domain_predecessors
                        .entry(value.into())
                        .or_default()
                        .extend_from_slice(key.origins());
                } else {
                    self.domain_predecessors_closed = false;
                }
            }
            let id = info.field("txnId");
            if let Some(value) = id.string() {
                self.catalog_ids.entry(value.into()).or_default().push(id);
            } else if !id.absent() {
                self.catalog_closed = false;
            }
            self.catalog_closed &= self.event_closed;
            self.observe(
                version,
                &protocol,
                &metadata,
                &metadata.field("schemaString").embedded(),
                &info,
                self.event_closed,
            );
        }
    }
}

fn integer_property(node: &Node, d: &mut Diagnostics<'_, '_>) -> Option<i64> {
    if !d.source_usable(node, Kind::String) {
        return None;
    }
    let value = node.string().and_then(|s| s.parse().ok());
    if value.is_none() {
        d.source_block(node, "integer property value is malformed");
    }
    value
}

#[cfg(test)]
fn record_work(index: usize) {
    WORK.with(|work| {
        let mut counts = work.get();
        counts[index] += 1;
        work.set(counts);
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lint::artifacts::replay::State;
    use crate::lint::{RawCommit, actions, facts, metadata};

    #[test]
    fn pending_originals_include_empty_events_and_flush_once_before_barriers() {
        // GIVEN: one positive feature use, an empty original, and fresh original source clocks.
        let mut raw = vec![
            RawCommit::new(
                0,
                concat!(
                    "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
                    "{\"metaData\":{\"id\":\"t\",\"format\":{\"provider\":\"parque\
                        t\",\"options\":{}},",
                    "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}\",",
                    "\"partitionColumns\":[],\"configuration\":{\"delta.appendOnly\":\"true\"}}}\n",
                    "{\"commitInfo\":{\"operation\":\"CREATE TABLE\"}}"
                ),
            ),
            RawCommit::new(1, ""),
            RawCommit::new(2, "{\"commitInfo\":{}}"),
        ];
        for (index, commit) in raw.iter_mut().enumerate() {
            commit.last_modified = Some(100 + index as i64);
        }
        let evidence = facts::prepare(&raw, 2);
        let env = evidence.commits.last().unwrap().environment();
        let prepared = metadata::prepare_actions(&env, &evidence.commits);
        let originals = actions::originals(&evidence.commits, &prepared.nodes);
        let mut state = State::default();
        state.request_metadata_history();
        // WHEN: the one cursor advances through every original, including the empty event.
        for (commit, input) in originals.iter().zip(&evidence.commits) {
            state.advance_original(commit, input.sources.first());
        }
        let history = state.metadata_history.as_mut().unwrap();
        assert_eq!(history.next_version, 2);
        assert!(
            history
                .event_info
                .as_ref()
                .unwrap()
                .field("operation")
                .absent()
        );
        assert_eq!(
            history.prior_clock.as_ref().and_then(Node::integer),
            Some(101)
        );
        assert_eq!(
            history.event_clock.as_ref().and_then(Node::integer),
            Some(102)
        );
        // THEN: a barrier flushes the last real original exactly once and retains positive use.
        std::sync::Arc::make_mut(history).barrier(3);
        assert_eq!(history.next_version, 3);
        assert!(history.uses.contains_key("appendOnly"));
        assert_eq!(history.uses["appendOnly"].origins()[0].source.version, 0);
        std::sync::Arc::make_mut(history).barrier(4);
        assert_eq!(history.next_version, 3);
        assert!(!history.closed);
    }
}

#[cfg(test)]
mod work_tests {
    use super::WORK;
    use crate::lint::{self, Config, RawCommit};
    use delta_kernel::actions::get_all_actions_schema;
    use delta_kernel::arrow::datatypes::Schema;
    use delta_kernel::arrow::json::ReaderBuilder;
    use delta_kernel::engine::arrow_conversion::TryIntoArrow;
    use serde_json::json;
    use std::io::Cursor;
    use std::sync::Arc;

    #[rstest::rstest]
    fn unrequested_history_performs_no_original_analysis(
        #[values("raw", "local", "native")] frontend: &str,
        #[values(false, true)] requested: bool,
    ) {
        // GIVEN: distinct catalog IDs and schemas would cause retained history work.
        let text = |id| {
            format!(
                "{{\"protocol\":{{\"minReaderVersion\":1,\"minWriterVersion\":2}}}}\n\
            {{\"metaData\":{{\"id\":\"t\",\"format\":{{\"provider\":\"parquet\",\"options\":{{}}}},\
            \"schemaString\":\"{{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[]}}\",\
            \"partitionColumns\":[],\"configuration\":{{}}}}}}\n\
            {{\"commitInfo\":{{\"txnId\":\"transaction-{id}\"}}}}"
            )
        };
        let raw: Vec<_> = (0..4).map(|v| RawCommit::new(v, text(v))).collect();
        let config = Config {
            metadata: requested,
            content: true,
            warnings_as_errors: false,
        };
        let table = tempfile::tempdir().unwrap();
        let log = table.path().join("_delta_log");
        std::fs::create_dir(&log).unwrap();
        for commit in &raw {
            std::fs::write(
                log.join(format!("{:020}.json", commit.version)),
                &commit.bytes,
            )
            .unwrap();
        }
        WORK.with(|work| work.set([0; 3]));
        // WHEN: the public frontend inspects the requested descriptor groups.
        let report = match frontend {
            "raw" => lint::inspect_commits(&raw, 3, &config).unwrap(),
            "local" => lint::inspect_local(table.path().to_str().unwrap(), 3, &config).unwrap(),
            "native" => {
                let schema: Schema = get_all_actions_schema().as_ref().try_into_arrow().unwrap();
                let batches = ReaderBuilder::new(Arc::new(schema))
                    .build(Cursor::new(text(3)))
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                lint::inspect_arrow(&batches, 3, &config)
            }
            _ => unreachable!(),
        };
        // THEN: no selected consumer means zero enter, observe or join work, not hidden work.
        let counts = WORK.with(std::cell::Cell::get);
        if requested {
            assert!(counts[0] > 0, "{counts:?}");
            if frontend != "native" {
                assert!(counts[1] > 0, "{counts:?}");
            }
        } else {
            assert_eq!(counts, [0; 3]);
            assert!(
                report
                    .exclusions()
                    .iter()
                    .any(|x| x.rule == "metadata.transition")
            );
        }
    }

    #[test]
    fn schema_evolution_resolves_each_adjacent_column_once() {
        // GIVEN: three retained mapped columns share one adjacent evolution query.
        let schema = json!({"type":"struct","fields":(1..=3).map(|id|json!({
            "name":format!("c{id}"),"type":"long","nullable":true,
            "metadata":{"delta.columnMapping.id":id,
                "delta.columnMapping.physicalName":format!("p{id}")}
        })).collect::<Vec<_>>()})
        .to_string();
        let metadata = json!({"id":"t","format":{"provider":"parquet","options":{}},
            "schemaString":schema,"partitionColumns":[],
            "configuration":{"delta.columnMapping.mode":"name"}});
        let commits = [
            RawCommit::new(
                0,
                format!(
                    "{{\"protocol\":{{\"minReaderVersion\":2,\"minWriterVersion\":5}}}}\n\
                {{\"metaData\":{metadata}}}"
                ),
            ),
            RawCommit::new(
                1,
                format!(
                    "{{\"commitInfo\":{{\"operation\":\"CHANGE COLUMN\"}}}}\n\
                {{\"metaData\":{metadata}}}"
                ),
            ),
        ];
        WORK.with(|work| work.set([0; 3]));
        // WHEN: the registered schema-evolution callback evaluates both predicate families.
        let report = lint::inspect_commits(&commits, 1, &Config::default()).unwrap();
        // THEN: one join per column serves nullability, record retention and type predicates.
        assert_eq!(WORK.with(std::cell::Cell::get)[2], 3);
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "metadata.schema.evolution")
        );
    }
}
