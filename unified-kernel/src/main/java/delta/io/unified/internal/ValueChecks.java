package delta.io.unified.internal;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Immutable collection checks shared by exported snapshot values. */
public final class ValueChecks {
    private ValueChecks() {}

    /** Requires an optional container; absence is represented by Optional.empty(). */
    public static <T> Optional<T> nonNullOptional(Optional<T> value, String name) {
        return Objects.requireNonNull(value, name);
    }

    /** Copies a list, rejecting null elements with the field name in the diagnostic. */
    public static <T> List<T> immutableList(List<T> value, String name) {
        Objects.requireNonNull(value, name);
        value.forEach(element -> Objects.requireNonNull(element, name + " element"));
        return List.copyOf(value);
    }

    /** Copies a map whose keys and values are required by the native representation. */
    public static <K, V> Map<K, V> immutableMap(Map<K, V> value, String name) {
        Objects.requireNonNull(value, name);
        value.forEach((key, element) -> {
            Objects.requireNonNull(key, name + " key");
            Objects.requireNonNull(element, name + " value");
        });
        return Map.copyOf(value);
    }

    /** Copies a present map while preserving absence and a present-empty map. */
    public static <K, V> Optional<Map<K, V>> immutableMapOptional(
            Optional<Map<K, V>> value, String name) {
        return nonNullOptional(value, name).map(map -> immutableMap(map, name));
    }

    /** Copies a present list while preserving absence and a present-empty list. */
    public static <T> Optional<List<T>> immutableListOptional(
            Optional<List<T>> value, String name) {
        return nonNullOptional(value, name).map(list -> immutableList(list, name));
    }
}
