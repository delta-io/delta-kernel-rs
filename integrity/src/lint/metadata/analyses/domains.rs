//! Canonical domain occurrences, local payload observations and qualified feature support.

use std::collections::BTreeSet;
use std::sync::Arc;

use delta_kernel::actions::DomainMetadata;

use super::Support;
use crate::lint::Fact;
use crate::lint::metadata::{Kind, MetadataFacts, Node, enabled, points, property, state_nodes};
use crate::lint::rules::RuleRun;
use crate::lint::visit::metadata::MetadataRoot;
use crate::lint::visit::typed::{Diagnostics, Provider};

/// Requests domain observations without requiring a valid configuration or schema.
pub(in crate::lint) fn domains() -> DomainProvider {
    DomainProvider
}
/// Capability for reconciled domains and the selected version's own domain records.
pub(in crate::lint) struct DomainProvider;
impl Provider<MetadataRoot> for DomainProvider {
    type Value<'a> = &'a Domains;
    fn get<'a>(facts: &'a MetadataFacts<'_>) -> Result<&'a Domains, String> {
        Ok(facts.point_domains())
    }
}

/// One domain analysis retains every occurrence and reuses canonical actions when constructible.
pub(in crate::lint) struct Domains {
    records: Vec<(Node, Result<DomainMetadata, String>)>,
    current: Arc<Support>,
    before: Support,
}
impl Domains {
    pub(in crate::lint::metadata) fn new(facts: &MetadataFacts<'_>) -> Self {
        let records = state_nodes(facts, "domainMetadata", &facts.domains)
            .into_iter()
            .map(|node| {
                let value = canonical(&node);
                (node, value)
            })
            .collect();
        Self {
            records,
            current: facts.point_protocols().governing_support.clone(),
            before: Support::new(&facts.before_protocol),
        }
    }
    pub(in crate::lint) fn each(
        &self,
        check: impl Fn(&DomainMetadata, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (node, canonical) in &self.records {
            if let Ok(domain) = canonical {
                d.with_source(node, |d| check(domain, d));
            }
        }
    }
    pub(in crate::lint::metadata) fn keys(
        &self,
        check: impl Fn(&DomainMetadata, &mut Diagnostics<'_, '_>),
        partial: impl Fn(&str, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (node, canonical) in &self.records {
            let name = node.field("domain");
            if !d.source_usable(&name, Kind::String) {
                continue;
            }
            d.with_source(&name, |d| {
                if let Ok(domain) = canonical {
                    check(domain, d);
                } else if let Some(name) = name.string() {
                    partial(name, d);
                }
            });
        }
    }
    pub(in crate::lint::metadata) fn markers(
        &self,
        check: impl Fn(i64, &mut Diagnostics<'_, '_>),
        d: &mut Diagnostics<'_, '_>,
    ) {
        for (node, canonical) in &self.records {
            let source_name = node.field("domain").string().map(str::to_owned);
            let name = canonical
                .as_ref()
                .ok()
                .map(DomainMetadata::domain)
                .or(source_name.as_deref());
            if name != Some("delta.rowTracking") {
                continue;
            }
            let text = node.field("configuration");
            if !d.source_usable(&text, Kind::String) {
                continue;
            }
            let config = text.embedded();
            if !d.source_usable(&config, Kind::Object) {
                continue;
            }
            let mark = config.field("rowIdHighWaterMark");
            if d.source_usable(&mark, Kind::Integer)
                && let Some(value) = mark.integer()
            {
                d.with_source(&mark, |d| check(value, d));
            }
        }
    }
    pub(in crate::lint::metadata) fn require_domain(
        &self,
        removed: bool,
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.support_for(Some(removed), d);
    }
    pub(in crate::lint::metadata) fn require_current(
        &self,
        name: &str,
        d: &mut Diagnostics<'_, '_>,
    ) {
        self.current.require(&[name], d);
    }
    fn support_for(&self, removed: Option<bool>, d: &mut Diagnostics<'_, '_>) {
        let before = self.before.fact("domainMetadata", false);
        if removed == Some(true) && matches!(before, Fact::Usable { value: true, .. }) {
            self.before.require(&["domainMetadata"], d);
        } else if removed == Some(true)
            && !matches!(before, Fact::Usable { value: false, .. })
            && !matches!(
                self.current.fact("domainMetadata", false),
                Fact::Usable { value: true, .. }
            )
        {
            d.gap_here("domain removal support is unavailable in preceding and governing protocol");
        } else {
            self.current.require(&["domainMetadata"], d);
        }
    }
    /// Only source/recovery uses partial observations; no fake complete domain is constructed.
    pub(in crate::lint::metadata) fn recover_dependencies(&self, d: &mut Diagnostics<'_, '_>) {
        for (node, canonical) in &self.records {
            if canonical.is_ok() {
                continue;
            }
            d.with_source(node, |d| {
                let removed = node.field("removed");
                self.support_for(removed.boolean(), d);
                let name = node.field("domain");
                if !d.source_usable(&name, Kind::String) {
                    return;
                }
                let Some(feature) = name
                    .string()
                    .and_then(crate::lint::metadata::points::system_feature)
                else {
                    return;
                };
                if d.source_usable(&removed, Kind::Boolean) && removed.boolean() == Some(false) {
                    self.current.require(&[feature], d);
                }
            });
        }
    }
    pub(in crate::lint::metadata) fn model_for(&self, source: &Node) -> Option<&DomainMetadata> {
        let mut matches = self.records.iter().filter(|(node, _)| {
            node.subject == source.subject && node.origins() == source.origins()
        });
        let (_, value) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        value.as_ref().ok()
    }
}

/// Resolves the resulting live domain once, retaining qualified sibling paths beside gaps.
pub(in crate::lint) fn clustering_paths(
    state: &crate::lint::artifacts::replay::State,
    run: &mut RuleRun<'_>,
) -> Vec<(Vec<String>, Node)> {
    let mut paths = Vec::new();
    let Some(domain) = state.domains.get("delta.clustering") else {
        state
            .metadata
            .block(run, "clustering column inventory is unavailable");
        return paths;
    };
    let removed = domain.field("removed");
    if removed.boolean() != Some(false) {
        removed.block(run, "live clustering domain cannot be established");
        return paths;
    }
    let columns = domain
        .field("configuration")
        .embedded()
        .field("clusteringColumns");
    if !columns.usable(Kind::Array, run) {
        return paths;
    }
    let mut seen = BTreeSet::new();
    let schema = state.metadata.field("schemaString").embedded();
    for column in columns.elements() {
        let parts = column.elements();
        let path = parts
            .iter()
            .map(|part| part.string().map(str::to_owned))
            .collect::<Option<Vec<_>>>();
        if !column.kind(Kind::Array) || path.as_ref().is_none_or(|p| p.is_empty()) {
            column.block(run, "clustering reference lacks qualified path segments");
            continue;
        }
        if path.as_ref().is_some_and(|path| seen.contains(path)) {
            column.block(
                run,
                "clustering reference population contains a duplicate path",
            );
            continue;
        }
        let Some(path) = clustering_path(&column, &mut seen, &state.protocol, run) else {
            continue;
        };
        if let Some(field) =
            resolve_clustering_column(&state.metadata, &schema, &path, &column, run)
        {
            if field.absent() {
                column.block(
                    run,
                    "clustering reference cannot resolve against governing metadata",
                );
            } else {
                paths.push((path, column));
            }
        }
    }
    if !state.live_domains_closed {
        columns.block(run, "clustering domain population is incomplete");
    }
    paths
}

fn canonical(node: &Node) -> Result<DomainMetadata, String> {
    if !node.kind(Kind::Object) || node.origins().iter().any(|origin| !origin.unique) {
        return Err("domain action object/source cohort is unavailable or ambiguous".into());
    }
    let domain = node.field("domain");
    let configuration = node.field("configuration");
    let removed = node.field("removed");
    match (domain.string(), configuration.string(), removed.boolean()) {
        (Some(domain), Some(configuration), Some(true)) => {
            Ok(DomainMetadata::remove(domain.into(), configuration.into()))
        }
        (Some(domain), Some(configuration), Some(false)) => {
            Ok(DomainMetadata::new(domain.into(), configuration.into()))
        }
        _ => Err("domain fields lack their independent canonical types/values".into()),
    }
}

pub(super) fn row_columns(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    let active = enabled(&facts.metadata, "delta.enableRowTracking");
    match active {
        Fact::Usable { value: false, .. } => {
            facts.metadata.inapplicable(run);
            return;
        }
        Fact::Usable { value: true, .. } => {}
        _ => {
            property(&facts.metadata, "delta.enableRowTracking")
                .block(run, "row tracking activation unavailable");
            return;
        }
    }
    let mut names = BTreeSet::new();
    let mode = property(&facts.metadata, "delta.columnMapping.mode");
    let physical = if mode.absent() || mode.string() == Some("none") {
        Some(false)
    } else if matches!(mode.string(), Some("name" | "id")) {
        Some(true)
    } else {
        mode.block(run, "column mapping interpretation is unavailable");
        None
    };
    let root = facts.schema.field("type");
    let table_schema = root.usable(Kind::String, run) && root.string() == Some("struct");
    if !table_schema {
        root.block(run, "table column enumeration requires a struct schema");
    }
    let fields = facts.schema.field("fields");
    let enumerated = fields.usable(Kind::Array, run);
    for key in [
        "delta.rowTracking.materializedRowIdColumnName",
        "delta.rowTracking.materializedRowCommitVersionColumnName",
    ] {
        let name = property(&facts.metadata, key);
        if !name.require(Kind::String, true, run) {
            continue;
        }
        let Some(text) = name.string() else {
            continue;
        };
        if !points::distinct_hidden_name(text, &mut names) {
            name.violation(
                run,
                "distinct nonempty hidden row-tracking column name",
                text,
            );
            continue;
        }
        if !table_schema || !enumerated {
            name.block(
                run,
                "table columns cannot be enumerated for collision checking",
            );
            continue;
        }
        if physical.is_none() {
            name.block(run, "physical-name applicability is unavailable");
        }
        for field in fields.elements() {
            if !field.usable(Kind::Object, run) {
                crate::lint::metadata::related_node(&name, &field)
                    .block(run, "schema field is unavailable");
                continue;
            }
            let logical = field.field("name");
            if logical.usable(Kind::String, run) {
                if logical
                    .string()
                    .is_some_and(|other| points::hidden_names_collide(text, other))
                {
                    crate::lint::metadata::related_node(&name, &logical).violation(
                        run,
                        "hidden column name distinct from table columns",
                        text,
                    );
                }
            } else {
                crate::lint::metadata::related_node(&name, &logical)
                    .block(run, "logical column name is unavailable");
            }
            if physical == Some(true) {
                let mapped = field
                    .field("metadata")
                    .field("delta.columnMapping.physicalName");
                if mapped.usable(Kind::String, run) {
                    if mapped
                        .string()
                        .is_some_and(|other| points::hidden_names_collide(text, other))
                    {
                        crate::lint::metadata::related_node(&name, &mapped).violation(
                            run,
                            "hidden column name distinct from table columns",
                            text,
                        );
                    }
                } else {
                    crate::lint::metadata::related_node(&name, &mapped)
                        .block(run, "physical column name is unavailable");
                }
            }
        }
    }
    match enabled(&facts.metadata, "delta.rowTrackingSuspended") {
        Fact::Usable { value: true, .. } => property(&facts.metadata, "delta.rowTrackingSuspended")
            .block(
                run,
                "enabled and suspended row tracking compatibility is not established",
            ),
        Fact::Usable { .. } => {}
        _ => property(&facts.metadata, "delta.rowTrackingSuspended")
            .block(run, "row tracking suspension unavailable"),
    }
}

pub(super) fn clustering_table(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    match facts.features.has("clustering") {
        Fact::Usable { value: false, .. } => {
            facts.metadata.inapplicable(run);
            return;
        }
        Fact::Usable { value: true, .. } => {}
        _ => {
            facts.protocol.block(run, "clustering support unavailable");
            return;
        }
    }
    let partitions = facts.metadata.field("partitionColumns");
    if partitions.usable(Kind::Array, run) {
        points::clustering_partitions(
            partitions.elements().len(),
            &mut Diagnostics::from_prepared(&partitions, &facts.protocol, run),
        );
    }
    match facts.domains.get("delta.clustering") {
        Some(node) => {
            let removed = node.field("removed");
            if removed.usable(Kind::Boolean, run) {
                let mut d = Diagnostics::from_prepared(node, &facts.protocol, run);
                if let Some(domain) = facts.point_domains().model_for(node) {
                    points::clustering_live(domain, &mut d);
                } else if let Some(removed) = removed.boolean() {
                    points::clustering_removal(removed, &mut d);
                }
            }
        }
        None if facts.domain_closed => points::missing_clustering_domain(
            &mut Diagnostics::from_prepared(&facts.metadata, &facts.protocol, run),
        ),
        None => facts
            .metadata
            .block(run, "clustering domain absence cannot be established"),
    }
}

pub(super) fn clustering_domain(node: &Node, facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) {
    let text = node.field("configuration");
    if !text.usable(Kind::String, run) {
        return;
    }
    let config = text.embedded();
    if !config.usable(Kind::Object, run) {
        return;
    }
    let columns = config.field("clusteringColumns");
    if !columns.usable(Kind::Array, run) {
        return;
    }
    clustering_columns(node, &columns, true, facts, run);
}

fn clustering_columns(
    node: &Node,
    columns: &Node,
    unambiguous: bool,
    facts: &MetadataFacts<'_>,
    run: &mut RuleRun<'_>,
) {
    if !columns.usable(Kind::Array, run) {
        return;
    }
    let mut seen = BTreeSet::new();
    for column in columns.elements() {
        let Some(path) = clustering_path(&column, &mut seen, &facts.protocol, run) else {
            continue;
        };
        let removed = node.field("removed");
        if !removed.usable(Kind::Boolean, run) || removed.boolean() == Some(true) {
            continue;
        }
        if !unambiguous {
            column.block(run, "clustering configuration is ambiguous");
            continue;
        }
        let Some(field) =
            resolve_clustering_column(&facts.metadata, &facts.schema, &path, &column, run)
        else {
            continue;
        };
        if field.absent() {
            column.violation(
                run,
                "resolvable clustering path",
                format!("unresolved path {path:?}"),
            );
            continue;
        }
        if let Some(value) = field.value()
            && let crate::lint::metadata::View::Kernel(
                crate::lint::metadata::kernel_view::KernelView::Field(field),
            ) = &value.view
        {
            points::clustering_type(
                field.data_type(),
                &mut Diagnostics::from_prepared(&column, &facts.protocol, run),
            );
            continue;
        }
        column.block(run, "clustering column comparability unavailable");
    }
}

fn clustering_path(
    column: &Node,
    seen: &mut BTreeSet<Vec<String>>,
    protocol: &Node,
    run: &mut RuleRun<'_>,
) -> Option<Vec<String>> {
    if !column.require(Kind::Array, true, run) {
        return None;
    }
    let mut path = Vec::new();
    let mut valid = true;
    for part in column.elements() {
        valid &= part.require(Kind::String, true, run);
        if let Some(part) = part.string() {
            path.push(part.to_owned());
        }
    }
    if valid
        && points::clustering_path(
            &path,
            seen,
            &mut Diagnostics::from_prepared(column, protocol, run),
        )
    {
        Some(path)
    } else {
        None
    }
}

fn resolve_clustering_column(
    metadata: &Node,
    schema: &Node,
    path: &[String],
    column: &Node,
    run: &mut RuleRun<'_>,
) -> Option<Node> {
    let configuration = metadata.field("configuration");
    if !configuration.usable(Kind::Object, run) {
        column.block(run, "clustering name interpretation unavailable");
        return None;
    }
    let mode = configuration.field("delta.columnMapping.mode");
    let physical = if mode.absent() || mode.string() == Some("none") {
        false
    } else if matches!(mode.string(), Some("name" | "id")) {
        true
    } else {
        mode.block(
            run,
            "column mapping mode unavailable for clustering path resolution",
        );
        return None;
    };
    let field = crate::lint::metadata::schema::resolve(schema, path, physical);
    if field.absent() {
        return Some(field);
    }
    if !field.usable(Kind::Object, run) {
        return None;
    }
    Some(field)
}
