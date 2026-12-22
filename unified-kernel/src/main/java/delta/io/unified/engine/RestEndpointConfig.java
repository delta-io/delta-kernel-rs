package delta.io.unified.engine;

/** Field-for-field representation of the kernel REST object-store endpoint configuration. */
public record RestEndpointConfig(
        String filesPrefix,
        String directoriesPrefix,
        String pageTokenParam,
        String startFromParam,
        String recursiveParam,
        String overwriteParam,
        String contentsField,
        String nextPageTokenField,
        String entryPathField,
        String entrySizeField,
        String entryIsDirectoryField,
        String entryLastModifiedField,
        String entryStripPrefix) {}
