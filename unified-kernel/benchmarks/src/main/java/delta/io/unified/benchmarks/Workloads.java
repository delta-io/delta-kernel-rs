package delta.io.unified.benchmarks;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Discovers local DAT cases and validates their tags, specifications, and serial registry entries.
 */
final class Workloads {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Set<String> SPEC_FIELDS =
            Set.of("type", "version", "timestamp", "predicate", "columns", "expected", "error");

    /** A named snapshot or metadata-scan operation, including optional version and predicate. */
    record Case(String name, String tableUrl, boolean read, Long version, String predicate) {}

    static List<Case> load(Path root, Path registryPath, String tags) throws IOException {
        JsonNode registry = JSON.readTree(registryPath.toFile());
        if (!registry.isObject()) throw new IllegalArgumentException("Registry must be an object");
        validateRegistry(registry);
        Set<String> required =
                tags == null || tags.isEmpty()
                        ? Set.of()
                        : new HashSet<>(Stream.of(tags.split(",", -1)).map(String::trim).toList());
        List<Case> cases = new ArrayList<>();
        try (Stream<Path> dirs = Files.list(root)) {
            for (Path dir : dirs.filter(Files::isDirectory).sorted().toList()) {
                JsonNode table = JSON.readTree(dir.resolve("tableInfo.json").toFile());
                String label = text(table, "name");
                JsonNode tableTags = table.path("tags");
                if (!tableTags.isMissingNode() && !tableTags.isArray()) {
                    throw new IllegalArgumentException("tags must be an array: " + dir);
                }
                if (!required.isEmpty()) {
                    boolean matches = false;
                    for (JsonNode tag : tableTags) {
                        if (!tag.isTextual())
                            throw new IllegalArgumentException("Invalid tag: " + dir);
                        matches |= required.contains(tag.textValue());
                    }
                    if (!matches) continue;
                }
                if (table.hasNonNull("catalogInfo")) {
                    throw new IllegalArgumentException(
                            "Catalog workloads are not supported: " + dir);
                }
                String tableUrl;
                if (table.hasNonNull("tablePath")) {
                    URI uri = URI.create(text(table, "tablePath"));
                    if (!"file".equals(uri.getScheme())) {
                        throw new IllegalArgumentException(
                                "Only local file tables are supported: " + uri);
                    }
                    tableUrl = uri.toString();
                } else {
                    Path data = dir.resolve("delta").toAbsolutePath();
                    if (!Files.isDirectory(data))
                        throw new IllegalArgumentException("Missing table: " + data);
                    tableUrl = data.toUri().toString();
                }
                Path specs = dir.resolve("specs");
                List<Path> files;
                try (Stream<Path> stream = Files.list(specs)) {
                    files =
                            stream.filter(Files::isRegularFile)
                                    .filter(p -> p.getFileName().toString().endsWith(".json"))
                                    .sorted()
                                    .toList();
                }
                if (files.isEmpty())
                    throw new IllegalArgumentException("No specifications in " + specs);
                for (Path file : files) {
                    String filename = file.getFileName().toString();
                    String caseName = filename.substring(0, filename.length() - 5);
                    JsonNode spec = JSON.readTree(file.toFile());
                    if (!spec.isObject())
                        throw new IllegalArgumentException("Invalid spec: " + file);
                    spec.fieldNames()
                            .forEachRemaining(
                                    field -> {
                                        if (!SPEC_FIELDS.contains(field)) {
                                            throw new IllegalArgumentException(
                                                    "Unsupported field " + field + " in " + file);
                                        }
                                    });
                    String type = text(spec, "type");
                    boolean read = type.equals("read");
                    if (!read
                            && !Set.of("snapshotConstruction", "snapshot_construction", "snapshot")
                                    .contains(type)) {
                        throw new IllegalArgumentException(
                                "Unsupported workload " + type + " in " + file);
                    }
                    if (spec.hasNonNull("timestamp"))
                        throw new IllegalArgumentException("Timestamp unsupported: " + file);
                    if (spec.hasNonNull("columns"))
                        throw new IllegalArgumentException("Columns unsupported: " + file);
                    Long version = null;
                    if (spec.hasNonNull("version")) {
                        JsonNode v = spec.get("version");
                        if (!v.isIntegralNumber() || !v.canConvertToLong() || v.longValue() < 0) {
                            throw new IllegalArgumentException("Invalid version: " + file);
                        }
                        version = v.longValue();
                    }
                    String predicate =
                            spec.hasNonNull("predicate") ? text(spec, "predicate") : null;
                    if (!read && predicate != null)
                        throw new IllegalArgumentException("Snapshot predicate: " + file);
                    JsonNode config = registry.path(dir.getFileName().toString()).path(caseName);
                    if (!read && !config.isMissingNode())
                        throw new IllegalArgumentException("Registry config for snapshot: " + file);
                    String base = label + "/" + caseName;
                    cases.add(
                            new Case(
                                    read ? base + "/serial" : base,
                                    tableUrl,
                                    read,
                                    version,
                                    predicate));
                }
            }
        }
        Set<String> names = new HashSet<>();
        for (Case c : cases)
            if (!names.add(c.name()))
                throw new IllegalArgumentException("Duplicate case: " + c.name());
        return cases;
    }

    private static void validateRegistry(JsonNode registry) {
        registry.fields()
                .forEachRemaining(
                        table -> {
                            if (!table.getValue().isObject())
                                throw new IllegalArgumentException(
                                        "Invalid table registry: " + table.getKey());
                            table.getValue()
                                    .fields()
                                    .forEachRemaining(
                                            entry -> {
                                                JsonNode configs = entry.getValue();
                                                if (!configs.isArray() || configs.isEmpty())
                                                    throw new IllegalArgumentException(
                                                            "Empty or invalid configs: "
                                                                    + entry.getKey());
                                                Set<String> names = new HashSet<>();
                                                for (JsonNode config : configs) {
                                                    if (!config.isObject()
                                                            || config.size() != 1
                                                            || !config.has("name")) {
                                                        throw new IllegalArgumentException(
                                                                "Unsupported registry config: "
                                                                        + config);
                                                    }
                                                    String name = text(config, "name");
                                                    if (!names.add(name))
                                                        throw new IllegalArgumentException(
                                                                "Duplicate config: " + name);
                                                    if (!name.equals("serial"))
                                                        throw new IllegalArgumentException(
                                                                "Unsupported config: " + name);
                                                }
                                            });
                        });
    }

    private static String text(JsonNode node, String key) {
        JsonNode value = node.get(key);
        if (value == null || !value.isTextual())
            throw new IllegalArgumentException("Expected string " + key);
        return value.textValue();
    }
}
