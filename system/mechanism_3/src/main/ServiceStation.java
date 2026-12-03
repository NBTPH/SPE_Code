package edu.hcmut.spe.mechanism3;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

public abstract class ServiceStation {
    static final class Record {
        long received, started, completed, workerId;
        int queueLength;
    }

    private final String name;
    private final BiConsumer<Request, Throwable> failureHandler;
    private final LinkedBlockingQueue<Request> queue = new LinkedBlockingQueue<>();
    private final AtomicInteger waitingRequests = new AtomicInteger();
    private final Record[] records;
    private Thread[] workers = new Thread[0];

    protected ServiceStation(String name, int requestCount, BiConsumer<Request, Throwable> failureHandler) {
        this.name = name;
        this.failureHandler = failureHandler;
        records = new Record[requestCount];
        for (int i = 0; i < requestCount; i++) records[i] = new Record();
    }

    final void start(int count) {
        workers = new Thread[count];
        for (int i = 0; i < count; i++) {
            workers[i] = Thread.ofVirtual().name(name.toLowerCase() + "-worker-" + i).start(this::work);
        }
    }

    final void receive(Request request) {
        records[(int) request.requestId()].received = System.nanoTime();
        waitingRequests.incrementAndGet();
        queue.add(request);
    }

    final boolean stopAndJoin() {
        boolean interrupted = Thread.interrupted();
        for (int i = 0; i < workers.length; i++) queue.add(Request.STOP);
        for (Thread worker : workers) {
            while (worker.isAlive()) {
                try {
                    worker.join();
                } catch (InterruptedException error) {
                    interrupted = true;
                }
            }
        }
        return interrupted;
    }

    final Record[] records() { return records; }
    final String name() { return name; }
    public final int workerCount() { return workers.length; }

    protected abstract void serve(Request request) throws Exception;

    protected void afterService(Request request) throws Exception { }

    private void work() {
        while (true) {
            Request request;
            try {
                request = queue.take();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
            if (request == Request.STOP) return;
            waitingRequests.decrementAndGet();
            Record record = records[(int) request.requestId()];
            record.started = System.nanoTime();
            record.workerId = Thread.currentThread().threadId();
            try {
                serve(request);
                record.completed = System.nanoTime();
                // Sample the atomic waiting count after completion. Concurrent enqueue/dequeue
                // operations may fall before or after this read; it is not a completion-time snapshot.
                record.queueLength = waitingRequests.get();
                afterService(request);
            } catch (Throwable error) {
                failureHandler.accept(request, error);
            }
        }
    }
}
