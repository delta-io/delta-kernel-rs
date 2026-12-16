package delta.io.unified.internal.util;

import java.util.List;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FileListingTest {
    @Test
    void ordersDecodedNamesByUnsignedUtf8Bytes() {
        var names = List.of("\ud800\udc00.json", "\ue000.json", "\u00e9.json", "a.json",
            "a%.json", "a space.json", ".hidden");
        assertEquals(List.of("a space.json", "a%.json", "a.json", "\u00e9.json",
                "\ue000.json", "\ud800\udc00.json"),
            FileListing.atOrAfter(names.stream(), name -> name, "a").toList());
    }

    @Test
    void includesUnicodeMarkerOrStartsAfterAbsentMarker() {
        var names = List.of("\ud800\udc00.json", "a.json", "\ue000.json");
        assertEquals(List.of("\ue000.json", "\ud800\udc00.json"),
            FileListing.atOrAfter(names.stream(), name -> name, "\ue000.json").toList());
        assertEquals(List.of("\ud800\udc00.json"),
            FileListing.atOrAfter(names.stream(), name -> name, "\uf000.json").toList());
    }

    @Test
    void emptyMarkerListsAllEntries() {
        assertEquals(List.of(".hidden", "a.json"),
            FileListing.atOrAfter(Stream.of("a.json", ".hidden"), name -> name, "").toList());
        assertEquals(List.of(),
            FileListing.atOrAfter(Stream.<String>empty(), name -> name, "").toList());
    }
}
