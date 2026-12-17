package lab3;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/**
 * Your stage 2 solution. Run: ./run.sh --impl lab3.StudentAggregator --rate 100
 */
public class StudentAggregator implements Aggregator {
    private static final long CLEANUP_RESERVE_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final Kit kit;
    private final ExecutorService executorService;

    private final Map<String, Semaphore> permitsByAirline = new ConcurrentHashMap<>();

    private static final class SearchRequests {
        private final Map<PriceKey, PriceResult> results = new ConcurrentHashMap<>();
        // The collector holds one party while request tasks can still start.
        private final Phaser active = new Phaser(1);
        private boolean closed;

        synchronized boolean tryStart() {
            if (closed) {
                return false;
            }
            active.register();
            return true;
        }

        synchronized void stopStarting() {
            closed = true;
        }

        void finished() {
            active.arriveAndDeregister();
        }

        void awaitFinished() {
            active.awaitAdvance(active.arriveAndDeregister());
        }
    }


    public StudentAggregator(Kit kit) {
        this(kit, Executors.newFixedThreadPool(kit.intOption("pool", 10)));
    }

    StudentAggregator(Kit kit, ExecutorService executorService) {
        this.kit = kit;
        this.executorService = executorService;
    }

    @Override
    public void close() {
        executorService.close();
    }

    @Override
    public CompletableFuture<Answer> search(Search s) {
        HashSet<PriceKey> keys = new LinkedHashSet<>();
        for (Search.Route route : s.routes()) {
            for (Flight flight : route.flights()) {
                keys.add(flight.priceKey());
            }
        }

        var requests = new SearchRequests();
        var completed = new ExecutorCompletionService<Void>(executorService);
        List<Future<Void>> submitted = new ArrayList<>();

        for (PriceKey key : keys) {
            submitted.add(completed.submit(() -> {
                if (!requests.tryStart()) {
                    return null;
                }
                try {
                    requests.results.put(key, getWithLimit(s, key));
                } finally {
                    requests.finished();
                }
                return null;
            }));
        }

        return CompletableFuture.supplyAsync(
                () -> {
                    try {
                        return collectAnswer(s, completed, submitted, requests);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new CompletionException(e);
                    }
                }
        );
    }

    private Answer collectAnswer(Search s,
                                 ExecutorCompletionService<Void> completed,
                                 List<Future<Void>> submitted,
                                 SearchRequests requests) throws InterruptedException {
        long collectUntil = s.deadlineNanos() - CLEANUP_RESERVE_NANOS;
        try {
            for (int i = 0; i < submitted.size(); i++) {
                long remainingNanos = collectUntil - System.nanoTime();
                if (remainingNanos <= 0 ||
                        completed.poll(remainingNanos, TimeUnit.NANOSECONDS) == null) {
                    break;
                }
            }
        } finally {
            requests.stopStarting();
            for (Future<Void> task : submitted) {
                task.cancel(true);
            }

            requests.awaitFinished();
        }
        return computeAnswer(s, requests.results);
    }

    private Answer computeAnswer(Search s, Map<PriceKey, PriceResult> resultMap) {
        List<Answer.RouteResult> routeResults = new ArrayList<>();
        for (Search.Route route : s.routes()) {

            int price = 0;
            Answer.RouteResult res = Answer.RouteResult.UNPRICED;
            boolean haveAllPrices = true;
            boolean noSeats = false;

            for (Flight flight: route.flights()) {

                PriceResult priceResult = resultMap.getOrDefault(flight.priceKey(), PriceResult.ERR);

                switch (priceResult.kind()) {
                    case OK -> {
                        if (priceResult.priceOf(flight.id()) == -1) {
                            res = Answer.RouteResult.NO_SEATS;
                            haveAllPrices = false;
                            noSeats = true;
                        } else {
                            price += priceResult.priceOf(flight.id());
                        }
                    }
                    case TIMEOUT, ERR, LIMIT -> {
                        haveAllPrices = false;
                    }
                }

                if (noSeats) break;
            }
            if (haveAllPrices) {
                res = Answer.RouteResult.priced(price);
            }
            routeResults.add(res);
        }
        return Answer.of(s, routeResults);
    }


    private PriceResult getWithLimit(Search s, PriceKey key) throws InterruptedException {
        Semaphore permits = permitsByAirline.computeIfAbsent(
                key.airline(), airline -> new Semaphore(kit.limit(airline)));

        long remainingNanos = s.remainingNanos() - CLEANUP_RESERVE_NANOS;

        if (remainingNanos <= 0 || !permits.tryAcquire(remainingNanos, TimeUnit.NANOSECONDS)) {
            return PriceResult.TIMEOUT;
        }

        try {
            remainingNanos = s.remainingNanos() - CLEANUP_RESERVE_NANOS;
            if (remainingNanos <= 0) {
                return PriceResult.TIMEOUT;
            }
            return kit.client().get(key, s.id(), Duration.ofNanos(remainingNanos));
        } finally {
            permits.release();
            ;
        }
    }
}
