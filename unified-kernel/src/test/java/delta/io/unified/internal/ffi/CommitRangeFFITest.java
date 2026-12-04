package delta.io.unified.internal.ffi;

import jnr.ffi.Runtime;

import delta.io.unified.CommitFileStatus;
import delta.io.unified.FileMeta;
import delta.io.unified.internal.ffi.bindings.FfiCommitFile;
import delta.io.unified.internal.ffi.bindings.FfiScope;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CommitRangeFFITest {
    private static final Runtime RUNTIME = Runtime.getSystemRuntime();
    private static final String FILE_PATH = "file:///table%20name/_delta_log/commit.json";

    @ParameterizedTest
    @ValueSource(longs = {0, 1, Long.MAX_VALUE})
    void readCommitFilePreservesRepresentableVersions(long version) {
        CommitFileStatus result;
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiCommitFile commitFile =
                FfiConverterUtils.allocate(scope, new FfiCommitFile(RUNTIME));
            commitFile.version.set(version);
            FfiConverterUtils.writeValueString(scope, commitFile.file.location, FILE_PATH);
            commitFile.file.last_modified.set(123);
            commitFile.file.size.set(456);

            result = CommitRangeFFI.readCommitFile(commitFile);
        }

        assertEquals(new CommitFileStatus(version, new FileMeta(FILE_PATH, 123, 456)), result);
    }

    @ParameterizedTest
    @CsvSource({
        "-9223372036854775808, 9223372036854775808",
        "-1, 18446744073709551615"
    })
    void readCommitFileRejectsVersionsOutsideJavaLong(long version, String unsignedVersion) {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            FfiCommitFile commitFile =
                FfiConverterUtils.allocate(scope, new FfiCommitFile(RUNTIME));
            commitFile.version.set(version);

            IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> CommitRangeFFI.readCommitFile(commitFile));
            assertEquals("commit file version exceeds Long.MAX_VALUE: " + unsignedVersion,
                error.getMessage());
        }
    }
}
