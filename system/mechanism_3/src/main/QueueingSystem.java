package edu.hcmut.spe.mechanism3;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;

public final class QueueingSystem {
    @SpringBootConfiguration
    @EnableAutoConfiguration
    static class Application { }

    private static final int SERVER_WORKERS = 1;
    private static final int COMPUTE_WORKERS = 1;
    private static final int STORAGE_WORKERS = 1;

    private final Path dataDirectory;
    private final Path storageFile;
    private final long programStartNs;
    private final Workload workload;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final Compute compute;
    private final Storage storage;
    private final Server server;

    public QueueingSystem(Path workloadFile, Path dataDirectory, long programStartNs) throws IOException {
        this.dataDirectory = dataDirectory;
        this.storageFile = dataDirectory.resolve("storage.bin");
        this.programStartNs = programStartNs;
        workload = new Workload(workloadFile);
        int count = workload.requests().size();
        compute = new Compute(count, request -> workload.responded(request, System.nanoTime()), this::fail);
        storage = new Storage(storageFile, count,
                request -> workload.responded(request, System.nanoTime()), this::fail);
        server = new Server(count, compute, storage, this::fail);
    }

    public Path run() throws IOException, InterruptedException {
        compute.start(COMPUTE_WORKERS);
        storage.start(STORAGE_WORKERS);
        server.start(SERVER_WORKERS);
        RuntimeException workloadFailure = null;
        boolean interrupted = false;
        try {
            workload.dispatch(server);
        } catch (InterruptedException error) {
            interrupted = true;
        } catch (RuntimeException error) {
            workloadFailure = error;
        } finally {
            interrupted |= server.stopAndJoin();
            interrupted |= compute.stopAndJoin();
            interrupted |= storage.stopAndJoin();
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
            throw new InterruptedException("Queueing system drained after interruption");
        }
        if (workloadFailure != null) throw new IllegalStateException("Workload dispatch failed", workloadFailure);
        if (failure.get() != null) throw new IllegalStateException("A request failed", failure.get());
        if (workload.completedRequests() != workload.requests().size()) {
            throw new IllegalStateException("Not every request completed");
        }
        return LogExporter.export(dataDirectory, programStartNs, workload, server, compute, storage);
    }

    public Workload workload() { return workload; }
    public Path storageFile() { return storageFile; }
    public int completedRequests() { return workload.completedRequests(); }
    public int stationCount(String name) {
        int count = 0;
        for (ServiceStation.Record record : stationRecords(name)) if (record.completed != 0) count++;
        return count;
    }

    public int observedWorkerCount(String name) {
        Set<Long> ids = new HashSet<>();
        for (ServiceStation.Record record : stationRecords(name)) if (record.workerId != 0) ids.add(record.workerId);
        return ids.size();
    }

    private ServiceStation.Record[] stationRecords(String name) {
        return switch (name) {
            case "Server" -> server.records();
            case "Compute" -> compute.records();
            case "Storage" -> storage.records();
            default -> throw new IllegalArgumentException("Unknown station: " + name);
        };
    }

    private void fail(Request request, Throwable error) { failure.compareAndSet(null, error); }

    public static void main(String[] args) throws Exception {
        long programStartNs = System.nanoTime();
        SpringApplication application = new SpringApplication(Application.class);
        application.setWebApplicationType(WebApplicationType.NONE);
        try (ConfigurableApplicationContext ignored = application.run()) {
            Path workloadFile = Path.of(args.length > 0 ? args[0] : "data/workload.csv");
            QueueingSystem system = new QueueingSystem(workloadFile, Path.of("data"), programStartNs);
            Path log = system.run();
            System.out.printf("Completed %d requests: Compute=%d, Storage=%d%n", system.completedRequests(),
                    system.stationCount("Compute"), system.stationCount("Storage"));
            System.out.printf("Virtual Thread workers: Server=%d/4, Compute=%d/1, Storage=%d/1%n",
                    system.observedWorkerCount("Server"), system.observedWorkerCount("Compute"),
                    system.observedWorkerCount("Storage"));
            System.out.println("CSV log: " + log);
            System.out.println("Storage file: " + system.storageFile());
        }
    }
}
