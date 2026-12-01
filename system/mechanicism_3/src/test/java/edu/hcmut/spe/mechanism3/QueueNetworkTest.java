package edu.hcmut.spe.mechanism3;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Comparator;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueueNetworkTest {
    @TempDir
    Path directory;

    @Test
    void drainsStationsRetainsComputeResultsAndWritesCompatibleCsv() throws Exception {
        Path trace = writeTrace();
        QueueingSystem system = new QueueingSystem(trace, directory, System.nanoTime());

        Path log = system.run();

        assertEquals(6, system.workload().requests().size());
        assertEquals(6, system.completedRequests());
        assertEquals(3, system.stationCount("Compute"));
        assertEquals(3, system.stationCount("Storage"));
        assertTrue(system.observedWorkerCount("Server") > 0 && system.observedWorkerCount("Server") <= 4);
        assertEquals(1, system.observedWorkerCount("Compute"));
        assertEquals(1, system.observedWorkerCount("Storage"));
        assertEquals("4181", system.workload().requests().get(4).result().toString());
        List<String> lines = Files.readAllLines(log);
        assertArrayEquals(storageBytesInProcessingOrder(lines), Files.readAllBytes(system.storageFile()));
        assertEquals("Number of request generated,6,,,", lines.getFirst());
        assertEquals("Requests:,,,,", lines.get(8));
        assertEquals("id,completed_at,response_time,,", lines.get(9));
        assertEquals("Server logs:,,,,", lines.get(18));
        assertEquals("id,received_at,started_at,completed_at,request_in_queue", lines.get(19));
        assertTrue(lines.contains("Compute logs:,,,,"));
        assertTrue(lines.contains("Storage logs:,,,,"));
        assertEquals(6, lines.subList(10, 16).stream().filter(line -> line.matches("\\d+,.*")).count());
        List<String> serverRows = lines.subList(20, 26);
        assertEquals(6, serverRows.size());
        String[] serverRequest = serverRows.getFirst().split(",");
        int computeStart = lines.indexOf("Compute logs:,,,,");
        String[] computeRequest = lines.subList(computeStart + 2, lines.size()).stream()
                .filter(line -> line.startsWith("0,")).findFirst().orElseThrow().split(",");
        assertTrue(Long.parseLong(serverRequest[3]) < Long.parseLong(computeRequest[3]));
        for (String line : lines.subList(10, 16)) {
            String[] request = line.split(",");
            assertTrue(Long.parseLong(request[1]) >= Long.parseLong(request[2]));
        }
        assertStationTimes(serverRows);
        assertStationTimes(lines.subList(computeStart + 2, computeStart + 5));
        int storageStart = lines.indexOf("Storage logs:,,,,");
        assertStationTimes(lines.subList(storageStart + 2, storageStart + 5));
        assertFifoProcessing(lines.subList(computeStart + 2, computeStart + 5));
        assertFifoProcessing(lines.subList(storageStart + 2, storageStart + 5));
        assertMeasurementOrder(lines, 6);
    }

    @Test
    void serverServiceDoesNotUseGlobalRequestOrderingSynchronization() throws Exception {
        assertTrue(!Modifier.isSynchronized(Server.class.getDeclaredMethod("serve", Request.class).getModifiers()));
    }

    @Test
    void serverWorkersOverlapAndMayDispatchOutOfRequestIdOrder() throws Exception {
        CountDownLatch secondParsed = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondCompleted = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Compute compute = new Compute(2, request -> {
            if (request.requestId() == 1) secondCompleted.countDown();
        }, (request, error) -> failure.compareAndSet(null, error));
        Storage storage = new Storage(directory.resolve("storage.bin"), 2, request -> { },
                (request, error) -> failure.compareAndSet(null, error));
        Server server = new Server(2, compute, storage, (request, error) -> failure.compareAndSet(null, error));
        Request first = new Request(0, "[COMPUTE][10]") {
            @Override void parsePayload() {
                try {
                    if (!secondParsed.await(2, TimeUnit.SECONDS)) throw new IllegalStateException("second Server worker did not overlap");
                    if (!releaseFirst.await(2, TimeUnit.SECONDS)) throw new IllegalStateException("first Server worker was not released");
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(error);
                }
                super.parsePayload();
            }
        };
        Request second = new Request(1, "[COMPUTE][10]") {
            @Override void parsePayload() {
                super.parsePayload();
                secondParsed.countDown();
            }
        };

        compute.start(1);
        storage.start(1);
        server.start(4);
        try {
            server.receive(first);
            server.receive(second);
            assertTrue(secondCompleted.await(2, TimeUnit.SECONDS));
        } finally {
            releaseFirst.countDown();
            server.stopAndJoin();
            compute.stopAndJoin();
            storage.stopAndJoin();
        }

        assertNull(failure.get());
        assertEquals(2, completed(server.records()));
        assertEquals(2, completed(compute.records()));
        assertNotEquals(server.records()[0].workerId, server.records()[1].workerId);
        assertTrue(compute.records()[1].received < compute.records()[0].received);
        assertTrue(compute.records()[1].started < compute.records()[0].started);
    }

    @Test
    void queueSampleCountsOnlyRequestsStillWaitingAndExcludesStopMarkers() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        ServiceStation station = new ServiceStation("QueueSample", 2, (request, error) -> { }) {
            @Override protected void serve(Request request) throws Exception {
                if (request.requestId() == 0) {
                    firstStarted.countDown();
                    if (!releaseFirst.await(2, TimeUnit.SECONDS)) throw new AssertionError("first service timed out");
                }
            }
        };
        station.start(1);
        station.receive(new Request(0, "[COMPUTE][1]"));
        assertTrue(firstStarted.await(1, TimeUnit.SECONDS));
        station.receive(new Request(1, "[COMPUTE][1]"));
        Thread shutdown = Thread.ofVirtual().start(station::stopAndJoin);
        releaseFirst.countDown();
        shutdown.join(TimeUnit.SECONDS.toMillis(3));

        assertTrue(!shutdown.isAlive());
        assertEquals(1, station.records()[0].queueLength);
        assertEquals(0, station.records()[1].queueLength);
    }

    @Test
    void reportsMalformedRequestsAfterDrainingWorkers() throws Exception {
        Path trace = writeTrace("[UNKNOWN][1]", "[STORAGE][0x41]");
        QueueingSystem system = new QueueingSystem(trace, directory, System.nanoTime());

        assertThrows(IllegalStateException.class, system::run);

        assertEquals(1, system.completedRequests());
        assertEquals(1, system.stationCount("Storage"));
        assertArrayEquals(new byte[]{0x41}, Files.readAllBytes(system.storageFile()));
    }

    @Test
    void interruptionDrainsAcceptedRequestsAndTerminates() throws Exception {
        Path trace = writeTraceWithOffsets(new long[]{1, 5_000_000_000L},
                "[STORAGE][0x41]", "[COMPUTE][10]");
        QueueingSystem system = new QueueingSystem(trace, directory, System.nanoTime());
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread runner = Thread.ofVirtual().start(() -> {
            try { system.run(); } catch (Throwable error) { failure.set(error); }
        });
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (system.completedRequests() == 0 && System.nanoTime() < deadline) Thread.sleep(1);
        runner.interrupt();
        runner.join(TimeUnit.SECONDS.toMillis(3));

        assertTrue(!runner.isAlive());
        assertTrue(failure.get() instanceof InterruptedException);
        assertEquals(1, system.completedRequests());
        assertArrayEquals(new byte[]{0x41}, Files.readAllBytes(system.storageFile()));
    }

    private Path writeTrace() throws Exception {
        return writeTrace(
                "[COMPUTE][5000]", "[STORAGE][0x41 0x42]", "[COMPUTE][10]",
                "[STORAGE][0x43]", "[COMPUTE][20]", "[STORAGE][0x44 0x45]");
    }

    private Path writeTrace(String... payloads) throws Exception {
        long[] offsets = new long[payloads.length];
        for (int i = 0; i < offsets.length; i++) offsets[i] = i + 1;
        return writeTraceWithOffsets(offsets, payloads);
    }

    private Path writeTraceWithOffsets(long[] offsets, String... payloads) throws Exception {
        Path trace = directory.resolve("workload.csv");
        List<String> rows = new ArrayList<>();
        rows.add("request_id,payload,arrival_offset_ns,request_count,arrival_rate,compute_fraction,fibonacci_mean,storage_mean,seed");
        for (int i = 0; i < payloads.length; i++) {
            rows.add(i + "," + payloads[i] + "," + offsets[i] + "," + payloads.length
                    + ",100,0.2,5000,256,26");
        }
        Files.write(trace, rows);
        return trace;
    }

    private static void assertStationTimes(List<String> rows) {
        for (String line : rows) {
            String[] station = line.split(",");
            assertTrue(Long.parseLong(station[1]) <= Long.parseLong(station[2]));
            assertTrue(Long.parseLong(station[2]) <= Long.parseLong(station[3]));
            assertTrue(Integer.parseInt(station[4]) >= 0);
        }
    }

    private static int completed(ServiceStation.Record[] records) {
        int count = 0;
        for (ServiceStation.Record record : records) if (record.completed != 0) count++;
        return count;
    }

    private static void assertMeasurementOrder(List<String> lines, int count) {
        int computeStart = lines.indexOf("Compute logs:,,,,");
        int storageStart = lines.indexOf("Storage logs:,,,,");
        for (int id = 0; id < count; id++) {
            String[] request = lines.get(10 + id).split(",");
            String serverLine = findRow(lines, 20, id);
            String[] server = serverLine.split(",");
            String[] downstream = (id % 2 == 0
                    ? findRow(lines, computeStart + 2, id)
                    : findRow(lines, storageStart + 2, id)).split(",");
            long send = Long.parseLong(request[1]) - Long.parseLong(request[2]);
            long response = Long.parseLong(request[1]);
            long serverReceive = Long.parseLong(server[1]);
            long serverStart = Long.parseLong(server[2]);
            long serverComplete = Long.parseLong(server[3]);
            long downstreamReceive = Long.parseLong(downstream[1]);
            long downstreamStart = Long.parseLong(downstream[2]);
            long downstreamComplete = Long.parseLong(downstream[3]);
            assertTrue(send <= serverReceive && serverReceive <= serverStart && serverStart <= serverComplete
                    && serverComplete <= downstreamReceive && downstreamReceive <= downstreamStart
                    && downstreamStart <= downstreamComplete && downstreamComplete <= response);
        }
    }

    private static String findRow(List<String> lines, int from, int id) {
        return lines.subList(from, lines.size()).stream()
                .filter(line -> line.startsWith(id + ",")).findFirst().orElseThrow();
    }

    private static byte[] storageBytesInProcessingOrder(List<String> lines) {
        int storageStart = lines.indexOf("Storage logs:,,,,");
        List<String[]> rows = lines.subList(storageStart + 2, lines.size()).stream()
                .filter(line -> line.matches("\\d+,.*"))
                .map(line -> line.split(","))
                .sorted(Comparator.comparingLong(row -> Long.parseLong(row[2])))
                .toList();
        List<Byte> bytes = new ArrayList<>();
        for (String[] row : rows) {
            int id = Integer.parseInt(row[0]);
            String payload = switch (id) {
                case 1 -> "0x41 0x42";
                case 3 -> "0x43";
                case 5 -> "0x44 0x45";
                default -> throw new AssertionError("Unexpected Storage request id " + id);
            };
            for (String token : payload.split(" ")) bytes.add((byte) Integer.parseInt(token.substring(2), 16));
        }
        byte[] result = new byte[bytes.size()];
        for (int i = 0; i < bytes.size(); i++) result[i] = bytes.get(i);
        return result;
    }

    private static void assertFifoProcessing(List<String> stationRows) {
        List<String[]> rows = stationRows.stream().map(line -> line.split(","))
                .sorted(Comparator.comparingLong(row -> Long.parseLong(row[2]))).toList();
        for (int i = 1; i < rows.size(); i++) {
            assertTrue(Long.parseLong(rows.get(i - 1)[1]) <= Long.parseLong(rows.get(i)[1]));
        }
    }
}
