package edu.hcmut.spe.mechanism3;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class StorageTest {
    @TempDir
    Path directory;

    @Test
    void truncatesOnceAndAppendsDecodedBytesWithoutChangingThem() throws Exception {
        Path file = directory.resolve("storage.bin");
        Files.write(file, new byte[]{0x7F});
        Storage storage = new Storage(file, 0, request -> { }, (request, error) -> { });

        assertArrayEquals(new byte[0], Files.readAllBytes(file));
        assertEquals(2, storage.append(new byte[]{0x41, 0x42}));
        assertEquals(1, storage.append(new byte[]{0x43}));
        assertArrayEquals(new byte[]{0x41, 0x42, 0x43}, Files.readAllBytes(file));
        assertEquals(3, Files.size(file));
    }
}
