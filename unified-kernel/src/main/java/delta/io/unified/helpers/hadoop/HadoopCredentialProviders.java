package delta.io.unified.helpers.hadoop;

import delta.io.unified.exceptions.APIException;

import org.apache.hadoop.conf.Configuration;

import java.lang.reflect.InvocationTargetException;
import java.net.URI;

/**
 * Reflection helpers for invoking host-provided Hadoop cloud credential plugins without linking
 * against any cloud SDK. Cloud-specific policy (which providers to look up, which methods carry the
 * credentials) lives in the per-cloud {@link ObjectStoreConfigAdapter} implementations; this class
 * only bridges the reflective calls those adapters make.
 */
final class HadoopCredentialProviders {
    private HadoopCredentialProviders() {}

    /** Instantiates {@code className} using the construction shapes Hadoop providers expose. */
    static Object instantiate(String className, URI uri, Configuration conf)
            throws ReflectiveOperationException {
        Class<?> clazz = Class.forName(className);
        try {
            return clazz.getConstructor(URI.class, Configuration.class).newInstance(uri, conf);
        } catch (NoSuchMethodException ignored) {
            // Try remaining construction shapes supported by Hadoop credential providers.
        }
        try {
            return clazz.getConstructor(Configuration.class).newInstance(conf);
        } catch (NoSuchMethodException ignored) {
            // Try remaining construction shapes supported by Hadoop credential providers.
        }
        try {
            return clazz.getMethod("getInstance", Configuration.class).invoke(null, conf);
        } catch (NoSuchMethodException ignored) {
            // Try remaining construction shapes supported by Hadoop credential providers.
        }
        return clazz.getConstructor().newInstance();
    }

    /**
     * Invokes the first no-arg method in {@code methodNames} that {@code target} exposes.
     *
     * <p>Callers list method names most-preferred first, e.g. the AWS SDK v2 name before its v1
     * equivalent ({@code resolveCredentials} before {@code getCredentials}).
     */
    static Object invokeFirst(Object target, String... methodNames) {
        for (String methodName : methodNames) {
            try {
                return target.getClass().getMethod(methodName).invoke(target);
            } catch (NoSuchMethodException ignored) {
                // Try the next supported SDK shape.
            } catch (IllegalAccessException | InvocationTargetException e) {
                throw new APIException(
                    "Unable to invoke credential provider method: " + methodName, e);
            }
        }
        throw new APIException(
            "Credential provider exposes none of: " + String.join(", ", methodNames));
    }

    /**
     * Invokes the first no-arg method in {@code methodNames} that returns a {@link String}.
     *
     * @return the string result, or {@code null} if none of the methods exist or return a String
     */
    static String stringMethod(Object target, String... methodNames) {
        for (String methodName : methodNames) {
            try {
                Object result = target.getClass().getMethod(methodName).invoke(target);
                return result instanceof String ? (String) result : null;
            } catch (NoSuchMethodException ignored) {
                // Try the next supported SDK shape.
            } catch (IllegalAccessException | InvocationTargetException e) {
                throw new APIException("Unable to invoke credential method: " + methodName, e);
            }
        }
        return null;
    }
}
