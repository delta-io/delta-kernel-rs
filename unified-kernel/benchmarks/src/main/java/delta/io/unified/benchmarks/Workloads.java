package delta.io.unified.benchmarks;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.CoercionAction;
import com.fasterxml.jackson.databind.cfg.CoercionInputShape;
import com.fasterxml.jackson.databind.exc.InvalidTypeIdException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.type.LogicalType;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/** Discovers local DAT cases and validates their tags, specs, and serial registry entries. */
final class Workloads {
    private static final ObjectMapper JSON = mapper();
    private static final TypeReference<Map<String, Map<String, List<Config>>>> REGISTRY_TYPE =
            new TypeReference<>() {};

    /** A named snapshot or metadata-scan operation, including optional version and predicate. */
    record Case(String name, String tableUrl, boolean read, Long version, String predicate) {}

    /** A Rust benchmark registry configuration. */
    record Config(@JsonProperty("name") String name) {}

    private static ObjectMapper mapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
        for (CoercionInputShape shape :
                List.of(
                        CoercionInputShape.Integer,
                        CoercionInputShape.Float,
                        CoercionInputShape.Boolean)) {
            mapper.coercionConfigFor(LogicalType.Textual).setCoercion(shape, CoercionAction.Fail);
        }
        mapper.coercionConfigFor(LogicalType.Integer)
                .setCoercion(CoercionInputShape.String, CoercionAction.Fail)
                .setCoercion(CoercionInputShape.EmptyString, CoercionAction.Fail);
        return mapper;
    }

    static List<Case> load(Path root, Path registryPath, String tags) throws IOException {
        Map<String, Map<String, List<Config>>> registry;
        try {
            registry = JSON.readValue(registryPath.toFile(), REGISTRY_TYPE);
        } catch (JsonMappingException e) {
            throw new IllegalArgumentException("Invalid registry: " + registryPath, e);
        }
        validateRegistry(registry);
        Set<String> required =
                tags == null || tags.isEmpty()
                        ? Set.of()
                        : new HashSet<>(Stream.of(tags.split(",", -1)).map(String::trim).toList());
        List<Case> cases = new ArrayList<>();
        try (Stream<Path> dirs = Files.list(root)) {
            for (Path dir : dirs.filter(Files::isDirectory).sorted().toList()) {
                TableInfo table;
                try {
                    table = TableInfo.fromJsonPath(JSON, dir.resolve("tableInfo.json"));
                } catch (JsonMappingException e) {
                    throw new IllegalArgumentException("Invalid table metadata: " + dir, e);
                }
                if (table == null || table.name == null) {
                    throw new IllegalArgumentException("Expected string name: " + dir);
                }
                if (!required.isEmpty() && table.tags.stream().noneMatch(required::contains))
                    continue;
                if (table.catalogInfo != null) {
                    throw new IllegalArgumentException(
                            "Catalog workloads are not supported: " + dir);
                }
                String tableUrl;
                if (table.tablePath != null) {
                    URI uri = URI.create(table.tablePath);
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
                    WorkloadSpec spec;
                    try {
                        spec = WorkloadSpec.fromJsonPath(JSON, file);
                    } catch (InvalidTypeIdException e) {
                        throw new IllegalArgumentException("Unsupported workload in " + file, e);
                    } catch (UnrecognizedPropertyException e) {
                        throw new IllegalArgumentException(
                                "Unsupported field " + e.getPropertyName() + " in " + file, e);
                    } catch (JsonMappingException e) {
                        throw new IllegalArgumentException("Invalid spec: " + file, e);
                    }
                    if (spec == null) throw new IllegalArgumentException("Invalid spec: " + file);
                    if (spec.timestamp != null)
                        throw new IllegalArgumentException("Timestamp unsupported: " + file);
                    if (spec.columns != null)
                        throw new IllegalArgumentException("Columns unsupported: " + file);
                    if (spec.version != null && spec.version < 0)
                        throw new IllegalArgumentException("Invalid version: " + file);
                    boolean read = spec instanceof ReadSpec;
                    String predicate =
                            read
                                    ? ((ReadSpec) spec).predicate
                                    : ((SnapshotConstructionSpec) spec).predicate;
                    if (!read && predicate != null)
                        throw new IllegalArgumentException("Snapshot predicate: " + file);
                    Map<String, List<Config>> tableRegistry =
                            registry.get(dir.getFileName().toString());
                    if (!read && tableRegistry != null && tableRegistry.containsKey(caseName))
                        throw new IllegalArgumentException("Registry config for snapshot: " + file);
                    String base = table.name + "/" + caseName;
                    cases.add(
                            new Case(
                                    read ? base + "/serial" : base,
                                    tableUrl,
                                    read,
                                    spec.version,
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

    private static void validateRegistry(Map<String, Map<String, List<Config>>> registry) {
        if (registry == null) throw new IllegalArgumentException("Registry must be an object");
        for (var table : registry.entrySet()) {
            if (table.getValue() == null)
                throw new IllegalArgumentException("Invalid table registry: " + table.getKey());
            for (var entry : table.getValue().entrySet()) {
                List<Config> configs = entry.getValue();
                if (configs == null || configs.isEmpty())
                    throw new IllegalArgumentException(
                            "Empty or invalid configs: " + entry.getKey());
                Set<String> names = new HashSet<>();
                for (Config config : configs) {
                    if (config == null || config.name() == null)
                        throw new IllegalArgumentException(
                                "Unsupported registry config: " + config);
                    if (!names.add(config.name()))
                        throw new IllegalArgumentException("Duplicate config: " + config.name());
                    if (!config.name().equals("serial"))
                        throw new IllegalArgumentException("Unsupported config: " + config.name());
                }
            }
        }
    }
}
