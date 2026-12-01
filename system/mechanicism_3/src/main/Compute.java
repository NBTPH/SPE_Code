package edu.hcmut.spe.mechanism3;

import java.math.BigInteger;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public final class Compute extends ServiceStation {
    private final Consumer<Request> responseHandler;

    public Compute(int requestCount, Consumer<Request> responseHandler,
                   BiConsumer<Request, Throwable> failureHandler) {
        super("Compute", requestCount, failureHandler);
        this.responseHandler = responseHandler;
    }

    public static BigInteger fibonacci(int n) {
        if (n <= 0) return BigInteger.ZERO;
        BigInteger lastNumber = BigInteger.ZERO;
        BigInteger number = BigInteger.ONE;
        if (n == 1) return lastNumber;
        for (int i = 0; i < n - 2; i++) {
            BigInteger previous = number;
            number = number.add(lastNumber);
            lastNumber = previous;
        }
        return number;
    }

    @Override
    protected void serve(Request request) {
        request.result(fibonacci(request.fibonacciIndex()));
    }

    @Override
    protected void afterService(Request request) {
        responseHandler.accept(request);
    }
}
