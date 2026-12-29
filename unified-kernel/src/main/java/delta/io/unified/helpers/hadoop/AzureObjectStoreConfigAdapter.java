package delta.io.unified.helpers.hadoop;

import delta.io.unified.exceptions.APIException;

import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.Locale;
import java.util.function.BiConsumer;

/**
 * Maps Azure ABFS/WASB Hadoop configuration to Rust {@code object_store} options.
 *
 * <p>Forwards the account-scoped {@code fs.azure.*} keys the engine understands (account key,
 * OAuth client id/secret, and the authority id derived from the OAuth endpoint), then bridges any
 * configured SAS-token provider into a {@code sas_key} for the table path.
 */
final class AzureObjectStoreConfigAdapter implements ObjectStoreConfigAdapter {

    @Override
    public boolean handles(String scheme) {
        if (scheme == null) {
            return false;
        }
        String normalized = scheme.toLowerCase(Locale.ROOT);
        return normalized.equals("abfs") || normalized.equals("abfss")
            || normalized.equals("wasb") || normalized.equals("wasbs");
    }

    @Override
    public void forward(Configuration conf, URI tableUri, BiConsumer<String, String> sink) {
        String account = tableUri.getHost();
        if (account == null || account.isEmpty()) {
            return;
        }
        forwardOption(conf, "fs.azure.account.key", account, "access_key", sink);
        forwardOption(conf, "fs.azure.account.oauth2.client.id", account, "client_id", sink);
        forwardOption(
            conf, "fs.azure.account.oauth2.client.secret", account, "client_secret", sink);
        String endpoint = accountOption(conf, "fs.azure.account.oauth2.client.endpoint", account);
        String authorityId = authorityIdFromEndpoint(endpoint);
        if (authorityId != null) {
            sink.accept("authority_id", authorityId);
        }
        String container = tableUri.getUserInfo();
        if (container == null || container.isEmpty()) {
            return;
        }
        String sas = conf.get("fs.azure.sas.fixed.token." + container + "." + account);
        if (sas != null) {
            sink.accept("sas_key", sas);
        }
        resolveSasToken(conf, tableUri, account, container, sink);
    }

    private static void forwardOption(
            Configuration conf,
            String key,
            String account,
            String objectStoreKey,
            BiConsumer<String, String> sink) {
        String value = accountOption(conf, key, account);
        if (value != null) {
            sink.accept(objectStoreKey, value);
        }
    }

    private static String accountOption(Configuration conf, String key, String account) {
        return conf.get(key + "." + account, conf.get(key));
    }

    private static String authorityIdFromEndpoint(String endpoint) {
        if (endpoint == null) {
            return null;
        }
        try {
            for (String segment : URI.create(endpoint).getPath().split("/")) {
                if (!segment.isEmpty()) {
                    return segment;
                }
            }
        } catch (IllegalArgumentException ignored) {
            // object_store will use its default authority.
        }
        return null;
    }

    /**
     * Bridges a configured Azure SAS-token provider into a {@code sas_key} option.
     *
     * <p>The provider is instantiated and invoked via reflection so the module links against no
     * Hadoop Azure SDK; see {@link HadoopCredentialProviders}.
     */
    private static void resolveSasToken(
            Configuration conf, URI uri, String account, String container,
            BiConsumer<String, String> sink) {
        String className = conf.get(
            "fs.azure.sas.token.provider.type." + account,
            conf.get("fs.azure.sas.token.provider.type"));
        if (className == null || className.isEmpty()) {
            return;
        }
        try {
            Object provider = HadoopCredentialProviders.instantiate(className, uri, conf);
            try {
                provider.getClass().getMethod("initialize", Configuration.class, String.class)
                    .invoke(provider, conf, account);
            } catch (NoSuchMethodException ignored) {
                // Some providers initialize through their constructor.
            }
            Object token = provider.getClass().getMethod(
                "getSASToken", String.class, String.class, String.class, String.class)
                .invoke(provider, account, container, uri.getPath(), "read");
            if (token instanceof String && !((String) token).isEmpty()) {
                sink.accept("sas_key", (String) token);
            }
        } catch (ReflectiveOperationException | LinkageError e) {
            throw new APIException(
                "Failed to resolve Azure SAS credentials from provider " + className, e);
        }
    }
}
