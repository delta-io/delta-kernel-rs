package delta.io.unified.snapshot;

import delta.io.unified.Snapshot.DomainMetadata;
import delta.io.unified.Snapshot.Protocol;

import java.util.Objects;

/** One typed non-file action retained in a V2 checkpoint hint. */
public sealed interface CheckpointNonFileAction {
    /** Action variants supported by a V2 checkpoint hint. */
    enum Kind { METADATA, PROTOCOL, TRANSACTION, DOMAIN_METADATA, CHECKPOINT_METADATA }

    /** Typed access to a checkpoint action. */
    interface Visitor<R> {
        /** Visits metadata with its original schema JSON. */
        R visitMetadata(Metadata value);
        /** Visits the table protocol. */
        R visitProtocol(Protocol value);
        /** Visits an application transaction. */
        R visitTransaction(SetTransaction value);
        /** Visits domain metadata. */
        R visitDomainMetadata(DomainMetadata value);
        /** Visits checkpoint metadata. */
        R visitCheckpointMetadata(CheckpointMetadata value);
    }

    /** Identifies the action variant. */
    Kind getKind();

    /** Dispatches to the visitor for this variant. */
    <R> R accept(Visitor<R> visitor);

    /** Creates a metadata action. */
    static CheckpointNonFileAction metadata(Metadata value) {
        return new MetadataAction(value);
    }

    /** A typed metadata action. */
    record MetadataAction(Metadata value) implements CheckpointNonFileAction {
        /** Requires an action value. */
        public MetadataAction { Objects.requireNonNull(value, "value"); }
        @Override public Kind getKind() { return Kind.METADATA; }
        @Override public <R> R accept(Visitor<R> visitor) {
            return visitor.visitMetadata(value);
        }
    }

    /** Creates a protocol action. */
    static CheckpointNonFileAction protocol(Protocol value) {
        return new ProtocolAction(value);
    }

    /** A typed protocol action. */
    record ProtocolAction(Protocol value) implements CheckpointNonFileAction {
        /** Requires an action value. */
        public ProtocolAction { Objects.requireNonNull(value, "value"); }
        @Override public Kind getKind() { return Kind.PROTOCOL; }
        @Override public <R> R accept(Visitor<R> visitor) {
            return visitor.visitProtocol(value);
        }
    }

    /** Creates a transaction action. */
    static CheckpointNonFileAction transaction(SetTransaction value) {
        return new TransactionAction(value);
    }

    /** A typed transaction action. */
    record TransactionAction(SetTransaction value) implements CheckpointNonFileAction {
        /** Requires an action value. */
        public TransactionAction { Objects.requireNonNull(value, "value"); }
        @Override public Kind getKind() { return Kind.TRANSACTION; }
        @Override public <R> R accept(Visitor<R> visitor) {
            return visitor.visitTransaction(value);
        }
    }

    /** Creates a domain metadata action. */
    static CheckpointNonFileAction domainMetadata(DomainMetadata value) {
        return new DomainMetadataAction(value);
    }

    /** A typed domain metadata action. */
    record DomainMetadataAction(DomainMetadata value) implements CheckpointNonFileAction {
        /** Requires an action value. */
        public DomainMetadataAction { Objects.requireNonNull(value, "value"); }
        @Override public Kind getKind() { return Kind.DOMAIN_METADATA; }
        @Override public <R> R accept(Visitor<R> visitor) {
            return visitor.visitDomainMetadata(value);
        }
    }

    /** Creates a checkpoint metadata action. */
    static CheckpointNonFileAction checkpointMetadata(CheckpointMetadata value) {
        return new CheckpointMetadataAction(value);
    }

    /** A typed checkpoint metadata action. */
    record CheckpointMetadataAction(CheckpointMetadata value) implements CheckpointNonFileAction {
        /** Requires an action value. */
        public CheckpointMetadataAction { Objects.requireNonNull(value, "value"); }
        @Override public Kind getKind() { return Kind.CHECKPOINT_METADATA; }
        @Override public <R> R accept(Visitor<R> visitor) {
            return visitor.visitCheckpointMetadata(value);
        }
    }
}
