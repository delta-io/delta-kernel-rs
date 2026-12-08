package delta.io.unified.helpers.hadoop;

import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.function.BiConsumer;

/**
 * Translates one cloud provider's Hadoop configuration -- static options and any configured
 * credential providers -- into Rust {@code object_store} options.
 *
 * <p>Each implementation owns everything specific to a single cloud (S3, Azure, GCS): the scheme
 * set it recognizes, the Hadoop keys it reads, and how it bridges that cloud's credential plugins.
 * {@link HadoopObjectStoreConfig} selects the adapter that {@link #handles(String) handles} the
 * table URI's scheme and delegates to it.
 */
interface ObjectStoreConfigAdapter {

    /** @return whether this adapter maps configuration for {@code scheme} (case-insensitive). */
    boolean handles(String scheme);

    /**
     * Sends this cloud's {@code object_store} option key-value pairs to {@code sink}.
     *
     * @param conf the captured Hadoop configuration
     * @param tableUri the table path parsed as a URI; its scheme is {@link #handles handled} here
     * @param sink receives each derived {@code object_store} option key and value
     */
    void forward(Configuration conf, URI tableUri, BiConsumer<String, String> sink);
}
