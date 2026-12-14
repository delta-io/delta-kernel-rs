package delta.io.unified.internal;

import delta.io.unified.StatsOptions;
import delta.io.unified.StructStats;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonStreamContext;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.HashSet;
import java.util.Optional;
import java.util.regex.Pattern;
import java.util.Map;
import java.util.Set;

/**
 * Accumulates scan allowances from the retained estimator's existing schema-token stream.
 * Mirrors kernel-rs StatsColumnFilter and min/max datatype eligibility; rerun the native statistics
 * grid in KernelSnapshotHintConverterSuite on each Kernel pin update to detect rule changes.
 */
final class SnapshotHintScanMemoryEstimator {
    private static final long SCAN_TYPE_BYTES = 384;
    private static final long STATISTICS_COPIES = 32;
    // Transient schema maps/strings have different owners from retained Metadata containers.
    private static final long SCAN_METADATA_ENTRY_BYTES = 144;
    private static final long NESTED_METADATA_OBJECT_BYTES = 384;
    private static final long METADATA_ARRAY_SLOT_BYTES = 32;
    private static final long STRING_HEADER_BYTES = 16;
    private static final long STATS_SCHEMA_COPIES = 3;
    private static final String BASE_STATS_NAMES = "numRecordstightBoundsnullCount";
    private static final String BOUND_STATS_NAMES = "minValuesmaxValues";
    private static final Names EMPTY = new Names(0, 0, 0, 0);

    // Jackson recycles parsing contexts. Remove each node at its end token before sibling reuse;
    // retain only active contexts, never a schema tree or a per-field summary.
    private final Map<JsonStreamContext, Node> nodes = new IdentityHashMap<>();
    private final Set<List<String>> paths;
    private final Set<String> partitions;
    private final boolean allIndexed;
    private final long indexedLimit;
    private long ordinal;
    private long bytes;
    private boolean complete = true;

    // Match kernel-rs ColumnName's ASCII identifiers, backtick escapes and Unicode whitespace.
    // Malformed explicit properties are ignored by Kernel, which uses the indexed limit instead.
    private static final Pattern COLUMN_SEGMENT = Pattern.compile(
        "\\s*(?:`((?:[^`]|``)*)`|([a-zA-Z_][a-zA-Z_0-9]*|))\\s*([.,]|$)",
        Pattern.UNICODE_CHARACTER_CLASS);

    SnapshotHintScanMemoryEstimator(StatsOptions statistics, Map<String, String> configuration,
            List<String> partitionColumns) {
        StructStats selection = statistics.structStats();
        List<List<String>> requested;
        if (selection instanceof StructStats.AllIndexed all) {
            var explicit = parseColumnNames(configuration.get("delta.dataSkippingStatsColumns"));
            allIndexed = explicit.isEmpty();
            requested = new ArrayList<>(explicit.orElseGet(List::of));
            requested.addAll(all.extraIndexed());
        } else {
            allIndexed = false;
            requested = selection instanceof StructStats.Columns columns
                ? columns.requested() : List.of();
        }
        paths = new HashSet<>(requested);
        partitions = Set.copyOf(partitionColumns);
        indexedLimit = indexedColumnLimit(configuration.get("delta.dataSkippingNumIndexedCols"));
    }

    private static long indexedColumnLimit(String value) {
        if (value == null || !value.matches("[+-]?[0-9]+")) return 32;
        try {
            long limit = Long.parseLong(value);
            return limit >= -1 ? limit : 32;
        } catch (NumberFormatException invalid) {
            return 32;
        }
    }

    private static Optional<List<List<String>>> parseColumnNames(String value) {
        if (value == null) return Optional.empty();
        List<List<String>> columns = new ArrayList<>();
        List<String> path = new ArrayList<>();
        var matcher = COLUMN_SEGMENT.matcher(value);
        int offset = 0;
        while (offset < value.length()) {
            matcher.region(offset, value.length());
            if (!matcher.lookingAt()) return Optional.empty();
            String quoted = matcher.group(1);
            String name = quoted == null ? matcher.group(2) : quoted.replace("``", "`");
            String ending = matcher.group(3);
            // Empty input or comma-separated empty columns have an empty path in Kernel.
            if (quoted != null || !name.isEmpty() || !path.isEmpty() || ending.equals(".")) {
                path.add(name);
            }
            if (!ending.equals(".")) {
                if (!path.isEmpty()) columns.add(List.copyOf(path));
                path.clear();
            }
            offset = matcher.end();
        }
        // A final dot denotes an empty last field (ColumnName accepts empty segments).
        if (!path.isEmpty()) {
            path.add("");
            columns.add(List.copyOf(path));
        }
        return Optional.of(columns);
    }

    long bytes() { return bytes; }

    boolean complete() { return complete; }

    private enum Kind { TYPE, FIELD, FIELDS, METADATA, METADATA_ARRAY }

    private static final class Node {
        private final Kind kind;
        private final Node parent;
        private List<String> path = List.of();
        private boolean statistics;
        private String name;
        private String type;
        private long nameBytes;
        private long physicalNameBytes = -1;
        private long scanBytes;
        private long metadataBytes;
        private long ownMetadataBytes;
        private long metadataEntries;
        private long elements;
        private Names nulls = EMPTY;
        private Names bounds = EMPTY;
        private long baseMetadata;

        private Node(Kind kind, Node parent) {
            this.kind = kind;
            this.parent = parent;
            if (parent != null) {
                path = parent.path;
                statistics = parent.statistics;
            }
            if (kind == Kind.TYPE) scanBytes = SCAN_TYPE_BYTES;
        }
    }

    private record Names(long entries, long logicalBytes, long physicalBytes, long metadataBytes) {
        private Names plus(Names other) {
            return new Names(Math.addExact(entries, other.entries),
                Math.addExact(logicalBytes, other.logicalBytes),
                Math.addExact(physicalBytes, other.physicalBytes),
                Math.addExact(metadataBytes, other.metadataBytes));
        }

        private Names times(int count) {
            return new Names(Math.multiplyExact(entries, count),
                Math.multiplyExact(logicalBytes, count), Math.multiplyExact(physicalBytes, count),
                Math.multiplyExact(metadataBytes, count));
        }
    }

    void accept(JsonParser parser, JsonToken token, JsonStreamContext previous) throws IOException {
        JsonStreamContext context = parser.getParsingContext();
        if (token.isStructEnd()) {
            Node node = nodes.remove(previous);
            if (node != null) finish(node);
            return;
        }
        if (token.isStructStart()) {
            Node parent = nodes.get(context.getParent());
            if (parent != null && parent.kind == Kind.METADATA_ARRAY) parent.elements++;
            Node node = null;
            String member = context.getParent().getCurrentName();
            if (token == JsonToken.START_OBJECT) {
                if (context.getParent().inRoot()) {
                    node = new Node(Kind.TYPE, null);
                    node.statistics = true;
                } else if (parent != null) {
                    if (parent.kind == Kind.FIELDS) node = new Node(Kind.FIELD, parent);
                    else if (parent.kind == Kind.FIELD && "type".equals(member)) {
                        node = new Node(Kind.TYPE, parent);
                        // Unusual member ordering uses the caller's conservative fallback.
                        if (parent.name == null) complete = false;
                    } else if (parent.kind == Kind.TYPE && ("elementType".equals(member)
                            || "keyType".equals(member) || "valueType".equals(member))) {
                        node = new Node(Kind.TYPE, parent);
                        node.statistics = false;
                    } else if ((parent.kind == Kind.FIELD && "metadata".equals(member))
                            || parent.kind == Kind.METADATA
                            || parent.kind == Kind.METADATA_ARRAY) {
                        node = new Node(Kind.METADATA, parent);
                    }
                }
            } else if (parent != null) {
                if (parent.kind == Kind.TYPE && "fields".equals(member)) {
                    node = new Node(Kind.FIELDS, parent);
                } else if (parent.kind == Kind.METADATA || parent.kind == Kind.METADATA_ARRAY) {
                    node = new Node(Kind.METADATA_ARRAY, parent);
                }
            }
            if (node != null) nodes.put(context, node);
            return;
        }
        Node node = nodes.get(context);
        if (node == null) return;
        if (token == JsonToken.FIELD_NAME) {
            if (node.kind == Kind.METADATA) {
                node.metadataEntries++;
                node.metadataBytes = Math.addExact(node.metadataBytes,
                    Math.addExact(SCAN_METADATA_ENTRY_BYTES, utf8Length(parser.currentName())));
            }
            return;
        }
        if (node.kind == Kind.METADATA_ARRAY) node.elements++;
        if (token != JsonToken.VALUE_STRING) return;
        String member = parser.currentName();
        if (node.kind == Kind.FIELD && "name".equals(member)) {
            node.name = parser.getText();
            node.nameBytes = utf8Length(node.name);
            List<String> path = new ArrayList<>(node.path);
            path.add(node.name);
            node.path = path;
            if (node.path.size() == 1 && partitions.contains(node.path.get(0))) {
                node.statistics = false;
            }
        } else if ((node.kind == Kind.FIELD || node.kind == Kind.TYPE)
                && "type".equals(member)) {
            node.type = parser.getText();
            if (node.kind == Kind.TYPE && !"struct".equals(node.type)) node.statistics = false;
        } else if (node.kind == Kind.METADATA || node.kind == Kind.METADATA_ARRAY) {
            long length = utf8Length(parser.getText());
            node.metadataBytes = Math.addExact(node.metadataBytes, length);
            if (node.kind == Kind.METADATA && node.parent.kind == Kind.FIELD
                    && "delta.columnMapping.physicalName".equals(member)) {
                node.parent.physicalNameBytes = length;
            }
        }
    }

    private void finish(Node node) {
        Node parent = node.parent;
        switch (node.kind) {
            case METADATA, METADATA_ARRAY -> {
                if (node.kind == Kind.METADATA_ARRAY && node.elements != 0) {
                    node.metadataBytes = Math.addExact(node.metadataBytes,
                        Math.multiplyExact(METADATA_ARRAY_SLOT_BYTES, Math.addExact(1, node.elements)));
                } else if (node.kind == Kind.METADATA && parent.kind != Kind.FIELD
                        && node.metadataEntries != 0) {
                    node.metadataBytes = Math.addExact(node.metadataBytes, NESTED_METADATA_OBJECT_BYTES);
                }
                if (parent.kind == Kind.FIELD) parent.ownMetadataBytes = node.metadataBytes;
                else parent.metadataBytes = Math.addExact(parent.metadataBytes, node.metadataBytes);
            }
            case FIELD -> finishField(node);
            case TYPE -> {
                if (parent == null) {
                    bytes = statisticsBytes(node);
                } else {
                    parent.scanBytes = Math.addExact(parent.scanBytes, node.scanBytes);
                    parent.metadataBytes = Math.addExact(parent.metadataBytes, node.metadataBytes);
                    if (parent.kind == Kind.FIELD) {
                        parent.type = node.type;
                        parent.nulls = node.nulls;
                        parent.bounds = node.bounds;
                        parent.baseMetadata = node.baseMetadata;
                    }
                }
            }
            case FIELDS -> { }
        }
    }

    private void finishField(Node field) {
        Node owner = field.parent.parent;
        if (field.name == null || field.type == null) complete = false;
        long ownScan = Math.addExact(SCAN_TYPE_BYTES,
            Math.addExact(Math.multiplyExact(2, field.nameBytes), field.ownMetadataBytes));
        owner.scanBytes = Math.addExact(owner.scanBytes, Math.addExact(ownScan, field.scanBytes));
        owner.metadataBytes = Math.addExact(owner.metadataBytes,
            Math.addExact(field.ownMetadataBytes, field.metadataBytes));
        if (!field.statistics || field.name == null || field.type == null) return;
        long physical = field.physicalNameBytes < 0 ? field.nameBytes : field.physicalNameBytes;
        if ("struct".equals(field.type)) {
            Names enclosing = new Names(2, field.nameBytes, physical, field.ownMetadataBytes);
            if (field.nulls.entries != 0) {
                field.nulls = field.nulls.plus(enclosing);
                field.baseMetadata = Math.addExact(field.baseMetadata, field.ownMetadataBytes);
            }
            if (field.bounds.entries != 0) field.bounds = field.bounds.plus(enclosing);
        } else {
            boolean selected = allIndexed && (indexedLimit < 0 || ordinal < indexedLimit);
            ordinal++;
            for (int length = 0; !selected && length <= field.path.size(); length++) {
                selected = paths.contains(field.path.subList(0, length));
            }
            if (!selected) return;
            field.nulls = new Names(1, field.nameBytes, physical, field.ownMetadataBytes);
            field.bounds = switch (field.type) {
                case "array", "map", "boolean", "binary", "void", "null", "variant" -> EMPTY;
                default -> field.nulls;
            };
            field.baseMetadata = Math.addExact(field.ownMetadataBytes, field.metadataBytes);
        }
        owner.nulls = owner.nulls.plus(field.nulls);
        owner.bounds = owner.bounds.plus(field.bounds);
        owner.baseMetadata = Math.addExact(owner.baseMetadata, field.baseMetadata);
    }

    private static long statisticsBytes(Node root) {
        if (root.nulls.entries == 0) return root.scanBytes;
        Names fixed = new Names(5, BASE_STATS_NAMES.length(),
            BASE_STATS_NAMES.length(), 0);
        if (root.bounds.entries != 0) {
            fixed = fixed.plus(new Names(4, BOUND_STATS_NAMES.length(),
                BOUND_STATS_NAMES.length(), 0));
        }
        Names names = fixed.plus(root.nulls).plus(root.bounds.times(2));
        long units = Math.addExact(Math.multiplyExact(names.entries, STATS_SCHEMA_COPIES * STRING_HEADER_BYTES),
            Math.addExact(names.logicalBytes, Math.multiplyExact(names.physicalBytes, 2)));
        long metadata = Math.addExact(root.baseMetadata,
            Math.addExact(root.nulls.metadataBytes,
                Math.multiplyExact(root.bounds.metadataBytes, 2)));
        return Math.addExact(root.scanBytes,
            Math.addExact(Math.multiplyExact(units, STATISTICS_COPIES), metadata));
    }

    private static long utf8Length(String value) {
        return SnapshotHintMemoryEstimator.utf8Length(value);
    }
}
