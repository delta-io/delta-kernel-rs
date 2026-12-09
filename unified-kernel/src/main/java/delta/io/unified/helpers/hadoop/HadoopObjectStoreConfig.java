package delta.io.unified.helpers.hadoop;

import delta.io.unified.exceptions.APIException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import java.net.URI;
import java.util.List;
import java.util.function.BiConsumer;

/**
 * Translates Hadoop cloud-storage configuration into Rust {@code object_store} options by
 * dispatching to the {@link ObjectStoreConfigAdapter} that handles the table URI's scheme.
 *
 * <p>All per-cloud logic -- static option mapping and credential-provider bridging -- lives in the
 * adapters (S3/Azure/GCS). Schemes without an adapter are left unconfigured; the engine falls back
 * to its own defaults (e.g. instance-profile credentials).
 */
public final class HadoopObjectStoreConfig {
    private static final List<ObjectStoreConfigAdapter> ADAPTERS = List.of(
        new S3ObjectStoreConfigAdapter(),
        new AzureObjectStoreConfigAdapter(),
        new GcsObjectStoreConfigAdapter());

    private HadoopObjectStoreConfig() {}

    /**
     * Sends the Hadoop-derived {@code object_store} options for {@code tablePath} to {@code sink}.
     *
     * @param hadoopConf captured Hadoop configuration, or {@code null} to forward nothing
     * @param tablePath the concrete table path; its scheme selects the cloud adapter
     * @param sink receives each derived {@code object_store} option key and value
     */
    public static void forward(
            Configuration hadoopConf, String tablePath, BiConsumer<String, String> sink) {
        if (hadoopConf == null) {
            return;
        }
        URI tableUri = tableUriOrThrow(tablePath);
        for (ObjectStoreConfigAdapter adapter : ADAPTERS) {
            if (adapter.handles(tableUri.getScheme())) {
                adapter.forward(hadoopConf, tableUri, sink);
                return;
            }
        }
    }

    private static URI tableUriOrThrow(String tablePath) {
        if (tablePath == null) {
            throw new APIException("Cannot resolve storage configuration without a table path");
        }
        try {
            // Hadoop's Path parses raw, unencoded paths (e.g. local paths with spaces).
            return new Path(tablePath).toUri();
        } catch (IllegalArgumentException e) {
            throw new APIException("Invalid table path: " + tablePath, e);
        }
    }
}
