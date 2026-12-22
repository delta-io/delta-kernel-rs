package delta.io.unified.helpers.hadoop;

import delta.io.unified.exceptions.APIException;

import org.apache.hadoop.conf.Configuration;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.function.BiConsumer;

/**
 * Maps AWS/S3A Hadoop configuration to Rust {@code object_store} options.
 *
 * <p>Bucket-specific settings under {@code fs.s3a.bucket.<bucket>.*} take precedence over
 * the corresponding {@code fs.s3a.*} settings. If {@code fs.s3a.aws.credentials.provider}
 * or its bucket override is configured, the adapter tries the providers in order and forwards
 * the first successful provider's access key, secret key, and optional session token.
 */
final class S3ObjectStoreConfigAdapter implements ObjectStoreConfigAdapter {
    private static final String BUCKET_PREFIX = "fs.s3a.bucket.";

    @Override
    public boolean handles(String scheme) {
        if (scheme == null) {
            return false;
        }
        String normalized = scheme.toLowerCase(Locale.ROOT);
        return normalized.equals("s3") || normalized.equals("s3a") || normalized.equals("s3n");
    }

    @Override
    public void forward(Configuration conf, URI tableUri, BiConsumer<String, String> sink) {
        String bucket = tableUri.getHost();
        forwardOption(conf, bucket, "endpoint.region", "region", sink);
        forwardOption(conf, bucket, "endpoint", "endpoint", sink);
        forwardOption(conf, bucket, "access.key", "access_key_id", sink);
        forwardOption(conf, bucket, "secret.key", "secret_access_key", sink);
        forwardOption(conf, bucket, "session.token", "session_token", sink);
        resolveCredentials(conf, tableUri, bucket, sink);
    }

    private static void forwardOption(
            Configuration conf,
            String bucket,
            String hadoopSuffix,
            String objectStoreKey,
            BiConsumer<String, String> sink) {
        String value = conf.get("fs.s3a." + hadoopSuffix);
        if (bucket != null) {
            value = conf.get(BUCKET_PREFIX + bucket + "." + hadoopSuffix, value);
        }
        if (value != null) {
            sink.accept(objectStoreKey, value);
        }
    }

    /**
     * Bridges configured S3A credential providers into static options.
     *
     * <p>Access/secret keys and the optional session token are read via reflection so the module
     * links against neither AWS SDK generation; see {@link HadoopCredentialProviders}.
     */
    private static void resolveCredentials(
            Configuration conf, URI uri, String bucket, BiConsumer<String, String> sink) {
        String providers = bucket == null ? null
            : conf.get(BUCKET_PREFIX + bucket + ".aws.credentials.provider");
        if (providers == null) {
            providers = conf.get("fs.s3a.aws.credentials.provider");
        }
        if (providers == null) {
            return;
        }
        List<Throwable> failures = new ArrayList<>();
        for (String configured : providers.split(",")) {
            String className = configured.trim();
            if (className.isEmpty()) {
                continue;
            }
            try {
                Object provider = HadoopCredentialProviders.instantiate(className, uri, conf);
                Object credentials = HadoopCredentialProviders.invokeFirst(
                    provider, "resolveCredentials", "getCredentials");
                String accessKey = HadoopCredentialProviders.stringMethod(
                    credentials, "accessKeyId", "getAWSAccessKeyId");
                String secretKey = HadoopCredentialProviders.stringMethod(
                    credentials, "secretAccessKey", "getAWSSecretKey");
                String sessionToken = HadoopCredentialProviders.stringMethod(
                    credentials, "sessionToken", "getSessionToken");
                if (accessKey == null || secretKey == null) {
                    throw new APIException(
                        "S3 credential provider returned incomplete credentials: " + className);
                }
                sink.accept("access_key_id", accessKey);
                sink.accept("secret_access_key", secretKey);
                if (sessionToken != null && !sessionToken.isEmpty()) {
                    sink.accept("session_token", sessionToken);
                }
                return;
            } catch (Exception | LinkageError e) {
                failures.add(new APIException(
                    "Failed to resolve S3 credentials from provider " + className, e));
            }
        }
        if (!failures.isEmpty()) {
            APIException error = new APIException(
                "All S3 credential providers failed: " + providers, failures.get(0));
            failures.subList(1, failures.size()).forEach(error::addSuppressed);
            throw error;
        }
    }
}
