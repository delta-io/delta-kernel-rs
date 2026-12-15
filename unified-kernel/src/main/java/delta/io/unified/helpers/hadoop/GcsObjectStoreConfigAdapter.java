package delta.io.unified.helpers.hadoop;

import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.Locale;
import java.util.function.BiConsumer;

/**
 * Maps Google Cloud Storage Hadoop configuration to Rust {@code object_store} options.
 *
 * <p>Forwards the static {@code fs.gs.*} keys the engine understands (service-account key file and
 * storage root URL). GCS has no dynamic credential-provider bridge: the Rust GCS
 * {@code object_store} builder accepts service-account or application-default credentials but not a
 * vended OAuth bearer token, so a Hadoop GCS token provider cannot be translated into an option.
 */
final class GcsObjectStoreConfigAdapter implements ObjectStoreConfigAdapter {

    @Override
    public boolean handles(String scheme) {
        return scheme != null && scheme.toLowerCase(Locale.ROOT).equals("gs");
    }

    @Override
    public void forward(Configuration conf, URI tableUri, BiConsumer<String, String> sink) {
        forwardOption(
            conf, "fs.gs.auth.service.account.json.keyfile", "google_service_account", sink);
        forwardOption(conf, "fs.gs.storage.root.url", "google_base_url", sink);
    }

    private static void forwardOption(
            Configuration conf, String hadoopKey, String objectStoreKey,
            BiConsumer<String, String> sink) {
        String value = conf.get(hadoopKey);
        if (value != null) {
            sink.accept(objectStoreKey, value);
        }
    }
}
