package edu.hcmut.spe.mechanism3;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class LogExporter {
    private LogExporter() { }

    static Path export(Path directory, long programStartNs, Workload workload,
                       ServiceStation... stations) throws IOException {
        Files.createDirectories(directory);
        for (int number = 0; ; number++) {
            Path path = directory.resolve("log_" + number + ".csv");
            try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                write(writer, programStartNs, workload, stations);
                return path;
            } catch (java.nio.file.FileAlreadyExistsException exists) {
                // Select the next numbered run file.
            }
        }
    }

    private static void write(BufferedWriter writer, long start, Workload workload,
                              ServiceStation... stations) throws IOException {
        Workload.Settings settings = workload.settings();
        row(writer, "Number of request generated", settings.requestCount(), "", "", "");
        row(writer, "Request arrival rate (request per second)", settings.arrivalRate(), "", "", "");
        row(writer, "Route proportional (how much of request goes to Compute)", settings.computeFraction(), "", "", "");
        row(writer, "Fibonacci nth mean", settings.fibonacciMean(), "", "", "");
        row(writer, "Number of bytes store mean", settings.storageMean(), "", "", "");
        row(writer, "Request workload and arrival rate random seed", settings.seed(), "", "", "");
        for (ServiceStation station : stations) {
            row(writer, station.name() + " workers", Integer.toString(station.workerCount()), "", "", "");
        }
        blank(writer); blank(writer);
        row(writer, "Requests:", "", "", "", "");
        row(writer, "id", "completed_at", "response_time", "", "");
        for (int id = 0; id < workload.records().length; id++) {
            Workload.RequestRecord record = workload.records()[id];
            row(writer, Integer.toString(id), relative(record.responded, start),
                    Long.toString(record.responded - record.sent), "", "");
        }
        for (ServiceStation station : stations) {
            blank(writer); blank(writer);
            row(writer, station.name() + " logs:", "", "", "", "");
            row(writer, "id", "received_at", "started_at", "completed_at", "request_in_queue");
            ServiceStation.Record[] records = station.records();
            for (int id = 0; id < records.length; id++) {
                ServiceStation.Record record = records[id];
                if (record.received != 0) {
                    row(writer, Integer.toString(id), relative(record.received, start),
                            relative(record.started, start), relative(record.completed, start),
                            Integer.toString(record.queueLength));
                }
            }
        }
    }

    private static String relative(long timestamp, long start) { return Long.toString(timestamp - start); }
    private static void blank(BufferedWriter writer) throws IOException { row(writer, "", "", "", "", ""); }
    private static void row(BufferedWriter writer, String... values) throws IOException {
        for (int i = 0; i < values.length; i++) {
            if (i > 0) writer.write(',');
            writer.write(values[i]);
        }
        writer.newLine();
    }
}
