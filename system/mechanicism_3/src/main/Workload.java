package edu.hcmut.spe.mechanism3;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.LockSupport;

public final class Workload {
    private static final String HEADER =
            "request_id,payload,arrival_offset_ns,request_count,arrival_rate,compute_fraction,fibonacci_mean,storage_mean,seed";

    static final class RequestRecord {
        long sent, responded;
    }

    private final Settings settings;
    private final List<ScheduledRequest> scheduled;
    private final List<Request> requests;
    private final RequestRecord[] records;

    public Workload(Path path) throws IOException {
        List<ScheduledRequest> loaded = new ArrayList<>();
        Settings loadedSettings = null;
        long previousArrival = -1;
        List<String> lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        if (lines.isEmpty() || !HEADER.equals(lines.getFirst())) throw new IOException("Unexpected workload trace header: " + path);
        for (String line : lines.subList(1, lines.size())) {
            if (line.isBlank()) continue;
            String[] fields = line.split(",", -1);
            if (fields.length != 9) throw new IOException("Malformed workload row: " + line);
            long requestId = Long.parseLong(fields[0]);
            long arrivalOffset = Long.parseLong(fields[2]);
            Settings rowSettings = new Settings(fields[3], fields[4], fields[5], fields[6], fields[7], fields[8]);
            if (loadedSettings == null) loadedSettings = rowSettings;
            else if (!loadedSettings.equals(rowSettings)) throw new IOException("Workload settings changed within the trace");
            if (requestId != loaded.size() || arrivalOffset <= previousArrival) {
                throw new IOException("Workload IDs and arrival offsets must be increasing");
            }
            loaded.add(new ScheduledRequest(new Request(requestId, fields[1]), arrivalOffset));
            previousArrival = arrivalOffset;
        }
        if (loadedSettings == null || Integer.parseInt(loadedSettings.requestCount()) != loaded.size()) {
            throw new IOException("Workload request count does not match its trace");
        }
        settings = loadedSettings;
        scheduled = List.copyOf(loaded);
        requests = scheduled.stream().map(ScheduledRequest::request).toList();
        records = new RequestRecord[requests.size()];
        for (int i = 0; i < records.length; i++) records[i] = new RequestRecord();
    }

    public List<Request> requests() { return requests; }
    Settings settings() { return settings; }
    RequestRecord[] records() { return records; }

    void dispatch(Server server) throws InterruptedException {
        long scheduleStart = System.nanoTime();
        for (ScheduledRequest item : scheduled) {
            waitUntil(scheduleStart + item.arrivalOffsetNs());
            records[(int) item.request().requestId()].sent = System.nanoTime();
            server.receive(item.request());
        }
    }

    void responded(Request request, long timestamp) {
        records[(int) request.requestId()].responded = timestamp;
    }

    int completedRequests() {
        int count = 0;
        for (RequestRecord record : records) if (record.responded != 0) count++;
        return count;
    }

    private static void waitUntil(long deadlineNs) throws InterruptedException {
        while (true) {
            if (Thread.interrupted()) throw new InterruptedException("Workload dispatch interrupted");
            long remaining = deadlineNs - System.nanoTime();
            if (remaining <= 0) return;
            LockSupport.parkNanos(remaining);
        }
    }

    record Settings(String requestCount, String arrivalRate, String computeFraction,
                    String fibonacciMean, String storageMean, String seed) { }

    private record ScheduledRequest(Request request, long arrivalOffsetNs) { }
}
