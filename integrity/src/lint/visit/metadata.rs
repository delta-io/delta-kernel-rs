//! End checks over the selected metadata frame, independent of original-commit traversal.

use std::marker::PhantomData;

use super::CommitVisitor;
use super::hooks::Checking;
use super::typed::{
    Diagnostics, EndAssertion, Finished, FunctionRun, Provider, Root, Running, State,
};
use crate::lint::actions::Action;
use crate::lint::metadata::{self, MetadataFacts, Node};
use crate::lint::rules::RuleRun;

/// Selected metadata is not an original commit or an artifact reconstruction root.
pub(in crate::lint) struct MetadataRoot;
impl Root for MetadataRoot {
    type Frame<'a> = MetadataFacts<'a>;
    fn actions<'a>(_: &'a MetadataFacts<'_>) -> &'a [Action] {
        &[]
    }
    fn anchor<'a>(facts: &'a MetadataFacts<'_>) -> &'a Node {
        &facts.protocol
    }
    fn closed(facts: &MetadataFacts<'_>) -> bool {
        facts.env.enumeration_closed
    }
    fn begin(facts: &MetadataFacts<'_>, run: &mut RuleRun<'_>) -> bool {
        metadata::begin(facts, run)
    }
}

/// Begins a selected metadata check without requesting canonical file actions or a table URL.
pub(in crate::lint) fn visit_metadata() -> CommitVisitor<(), (), (), (), (), (), MetadataRoot> {
    CommitVisitor {
        init: (),
        adds: (),
        removes: (),
        commits: (),
        marker: PhantomData,
        root: PhantomData,
    }
}

impl<P: Provider<MetadataRoot>> CommitVisitor<P, (), (), (), (), (), MetadataRoot> {
    /// Installs one end check over its declared shared analyses.
    pub(in crate::lint) fn on_commit<F>(
        self,
        check: F,
    ) -> CommitVisitor<P, (), (), (), (F,), Checking, MetadataRoot>
    where
        F: Fn(&State<'_, P, MetadataRoot>, &mut Diagnostics<'_, '_>) + Sync,
    {
        CommitVisitor {
            init: (),
            adds: (),
            removes: (),
            commits: (check,),
            marker: PhantomData,
            root: PhantomData,
        }
    }
}

impl<P: Provider<MetadataRoot>, F> CommitVisitor<P, (), (), (), (F,), Checking, MetadataRoot>
where
    F: Fn(&State<'_, P, MetadataRoot>, &mut Diagnostics<'_, '_>) + Sync,
{
    /// Finishes construction; all enabled end checks still collect their independent failures.
    pub(in crate::lint) fn finish_commit(self) -> EndAssertion<P, F, MetadataRoot> {
        EndAssertion::new(self.commits.0)
    }
}

impl State<'_, metadata::analyses::action_contracts::ActionContractsProvider, MetadataRoot> {
    /// Borrows selected table-action operands without requiring a complete configuration.
    pub(in crate::lint) fn action_contracts(
        &self,
    ) -> &metadata::analyses::action_contracts::ActionContracts<'_> {
        &self.value
    }
}

impl State<'_, metadata::analyses::ProtocolProvider, MetadataRoot> {
    pub(in crate::lint) fn protocols(&self) -> &metadata::analyses::Protocols {
        self.value
    }
}
impl Finished<MetadataRoot> for fn(&MetadataFacts<'_>, &mut RuleRun<'_>) {
    fn start<'a>(&'a self, _: &'a MetadataFacts<'_>) -> Box<dyn Running<MetadataRoot> + 'a> {
        Box::new(FunctionRun(*self))
    }
}

impl State<'_, metadata::analyses::PropertyProvider, MetadataRoot> {
    pub(in crate::lint) fn properties(&self) -> &metadata::analyses::Properties {
        self.value
    }
}

impl State<'_, metadata::analyses::DomainProvider, MetadataRoot> {
    pub(in crate::lint) fn domains(&self) -> &metadata::analyses::Domains {
        self.value
    }
}

impl State<'_, metadata::fields::FieldProvider, MetadataRoot> {
    /// Borrows the once-prepared canonical field and collection-type inventory.
    pub(in crate::lint) fn fields(&self) -> &metadata::fields::Fields {
        self.value
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::lint::metadata::analyses::protocols;
    use crate::lint::report::Builder;
    use crate::lint::visit::typed;
    use crate::lint::{Config, RawCommit, actions, facts};

    #[test]
    fn metadata_author_recipe_borrows_canonical_protocol_without_configuration_or_file_actions() {
        // GIVEN: no metadata, table URL, original file actions or constructible configuration.
        let raw = [RawCommit::new(
            0,
            r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}"#,
        )];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = metadata::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let calls = AtomicUsize::new(0);
        let assertion = visit_metadata()
            .with_state(protocols())
            .on_commit(|state, d| {
                state.protocols().each(
                    |protocol, _| {
                        assert_eq!(protocol.min_reader_version(), 1);
                        assert_eq!(protocol.min_writer_version(), 2);
                        calls.fetch_add(1, Ordering::Relaxed);
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the exact finished-root dispatcher used by registration executes the recipe.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.protocol.compatibility", &assertion)],
            &facts,
            &mut builder,
        );
        // THEN: a canonical Protocol reaches the author exactly once without legacy callbacks.
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let report = builder.finish();
        assert!(
            !report
                .findings()
                .iter()
                .any(|d| d.rule == "metadata.protocol.compatibility")
        );
        assert!(report.coverage().iter().any(|c| {
            c.rule == "metadata.protocol.compatibility"
                && c.disposition == crate::lint::Disposition::Evaluated
        }));
    }
    #[test]
    fn metadata_author_recipe_borrows_original_canonical_domain_and_tombstone() {
        // GIVEN: a user-domain tombstone with an opaque payload and no metadata/configuration.
        let raw = [RawCommit::new(
            0,
            concat!(
                concat!(
                    r#"{"protocol":{"minReaderVersion":1,"minWriterVersion":7,"#,
                    r#""writerFeatures":["domainMetadata"]}}"#
                ),
                "\n",
                concat!(
                    r#"{"domainMetadata":{"domain":"app.state","#,
                    r#""configuration":"opaque","removed":true}}"#
                ),
            ),
        )];
        let prepared = facts::prepare(&raw, 0);
        let env = prepared.commits.last().unwrap().environment();
        let nodes = metadata::prepare_actions(&env, &prepared.commits);
        let originals = actions::originals(&prepared.commits, &nodes.nodes);
        let facts = MetadataFacts::new(&env, &prepared.commits, nodes, &originals);
        let calls = AtomicUsize::new(0);
        let assertion = visit_metadata()
            .with_state(metadata::analyses::domains())
            .on_commit(|state, d| {
                state.domains().each(
                    |domain, d| {
                        assert_eq!(domain.domain(), "app.state");
                        assert_eq!(domain.configuration(), "opaque");
                        assert!(domain.is_removed());
                        calls.fetch_add(1, Ordering::Relaxed);
                        d.evaluated_here();
                    },
                    d,
                );
            })
            .finish_commit();
        let mut builder = Builder::new(0, &Config::default());
        // WHEN: the same root/end executor supplies the actual canonical action to the author.
        typed::dispatch_root::<MetadataRoot>(
            &[("metadata.domain.dependency", &assertion)],
            &facts,
            &mut builder,
        );
        // THEN: the tombstone is neither dropped nor changed into an invented live domain.
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        assert!(
            !builder
                .finish()
                .findings()
                .iter()
                .any(|d| d.rule == "metadata.domain.dependency")
        );
    }
}
