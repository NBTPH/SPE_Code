package edu.hcmut.spe.mechanism3;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public final class Storage extends ServiceStation {
    private final Path file;
    private final Consumer<Request> responseHandler;

    public Storage(Path file, int requestCount, Consumer<Request> responseHandler,
                   BiConsumer<Request, Throwable> failureHandler) throws IOException {
        super("Storage", requestCount, failureHandler);
        this.file = file;
        this.responseHandler = responseHandler;
        Files.createDirectories(file.toAbsolutePath().getParent());
        try (OutputStream ignored = Files.newOutputStream(file,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) { }
    }

    public int append(byte[] payload) throws IOException {
        try (OutputStream output = Files.newOutputStream(file,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
            output.write(payload);
        }
        return payload.length;
    }

    @Override
    protected void serve(Request request) throws IOException {
        append(request.storageBytes());
    }

    @Override
    protected void afterService(Request request) {
        responseHandler.accept(request);
    }
}
