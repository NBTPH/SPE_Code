package edu.hcmut.spe.mechanism3;

import org.junit.jupiter.api.Test;

import java.math.BigInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ComputeTest {
    @Test
    void matchesTheOneBasedFibonacciIndexingConvention() {
        assertEquals(BigInteger.ZERO, Compute.fibonacci(0));
        assertEquals(BigInteger.ZERO, Compute.fibonacci(1));
        assertEquals(BigInteger.ONE, Compute.fibonacci(2));
        assertEquals(BigInteger.ONE, Compute.fibonacci(3));
        assertEquals(BigInteger.valueOf(3), Compute.fibonacci(5));
        assertEquals(BigInteger.valueOf(34), Compute.fibonacci(10));
        assertEquals(BigInteger.valueOf(4_181), Compute.fibonacci(20));
    }

    @Test
    void computesTheFullFibonacciValueAtTheWorkloadMean() {
        assertEquals(2_090, String.valueOf(Compute.fibonacci(10_000)).length());
    }
}
