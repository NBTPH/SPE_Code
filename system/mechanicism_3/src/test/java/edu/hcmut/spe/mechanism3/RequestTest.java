package edu.hcmut.spe.mechanism3;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RequestTest {
    @Test
    void requestKeepsItsIdAndPayloadAlongWithTheComputedResult() throws NoSuchFieldException {
        assertEquals(long.class, Request.class.getDeclaredField("requestId").getType());
        assertEquals(String.class, Request.class.getDeclaredField("payload").getType());
        assertEquals(java.math.BigInteger.class, Request.class.getDeclaredField("result").getType());
    }

    @Test
    void parsesComputeAndStoragePayloads() {
        Request compute = new Request(1L, "[COMPUTE][10000]");
        Request storage = new Request(2L, "[STORAGE][0x41 0x42 0x43]");

        assertEquals("COMPUTE", compute.operation());
        assertEquals(10_000, compute.fibonacciIndex());
        assertEquals("STORAGE", storage.operation());
        assertArrayEquals(new byte[]{0x41, 0x42, 0x43}, storage.storageBytes());
    }

    @Test
    void rejectsMalformedPayloads() {
        assertThrows(IllegalArgumentException.class, () -> new Request(1L, "[UNKNOWN][1]").operation());
        assertThrows(IllegalArgumentException.class, () -> new Request(1L, "[COMPUTE][x]").fibonacciIndex());
        assertThrows(IllegalArgumentException.class, () -> new Request(1L, "[STORAGE][]").storageBytes());
        assertThrows(IllegalArgumentException.class, () -> new Request(1L, "[STORAGE][0x4]").storageBytes());
        assertThrows(IllegalArgumentException.class, () -> new Request(1L, "[STORAGE][0xＡＢ]").storageBytes());
    }
}
