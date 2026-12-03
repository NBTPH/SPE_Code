package edu.hcmut.spe.mechanism3;

import java.util.function.BiConsumer;

public final class Server extends ServiceStation {
    private final Compute compute;
    private final Storage storage;

    public Server(int requestCount, Compute compute, Storage storage,
                  BiConsumer<Request, Throwable> failureHandler) {
        super("Server", requestCount, failureHandler);
        this.compute = compute;
        this.storage = storage;
    }

    @Override
    protected void serve(Request request) {
        request.parsePayload();
    }

    @Override
    protected void afterService(Request request) {
        if (request.operation().equals("COMPUTE")) compute.receive(request);
        else storage.receive(request);
    }
}
