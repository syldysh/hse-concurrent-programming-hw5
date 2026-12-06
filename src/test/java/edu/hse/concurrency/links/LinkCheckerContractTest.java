package edu.hse.concurrency.links;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static edu.hse.concurrency.links.LinkResult.Status.OK;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(10)
class LinkCheckerContractTest {

    private static final URI START = URI.create("https://docs.example/");
    private static final Duration TIMEOUT = Duration.ofSeconds(4);

    @Test
    void rejectsNullArguments() {
        PageFetcher fetcher = uri -> page();

        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(null));
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(null, Thread.ofVirtual().factory()));
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(fetcher, null));
        assertThrows(NullPointerException.class, () -> new LinkCheckerImpl(fetcher).check(null));
    }

    @Test
    void emptySeedsReturnWithoutFetchingEvenWithTinyTimeout() throws Exception {
        var calls = new AtomicInteger();
        var checker = new LinkCheckerImpl(uri -> {
            calls.incrementAndGet();
            return page();
        });

        CheckReport report = checker.check(
                new CheckRequest("empty", List.of(), 10, Duration.ofNanos(1), 1, 1));

        assertFalse(report.timedOut());
        assertTrue(report.results().isEmpty());
        assertEquals(0, calls.get());
    }

    @Test
    void preexistingInterruptWinsForEmptyAndNonemptySeeds() {
        var calls = new AtomicInteger();
        var checker = new LinkCheckerImpl(uri -> {
            calls.incrementAndGet();
            return page();
        });

        for (List<URI> seeds : List.of(List.<URI>of(), List.of(START))) {
            Thread.currentThread().interrupt();
            try {
                assertThrows(InterruptedException.class,
                        () -> checker.check(new CheckRequest("interrupted", seeds, 0, TIMEOUT, 1, 1)));
            } finally {
                Thread.interrupted();
            }
        }
        assertEquals(0, calls.get());
    }

    @Test
    void zeroDepthChecksOnlyDistinctSeeds() throws Exception {
        var calls = new ConcurrentHashMap<URI, AtomicInteger>();
        var checker = new LinkCheckerImpl(uri -> {
            calls.computeIfAbsent(uri, ignored -> new AtomicInteger()).incrementAndGet();
            return page("/child");
        });

        CheckReport report = checker.check(new CheckRequest("seeds",
                List.of(START, URI.create("https://DOCS.example:443/#top")), 0, TIMEOUT, 2, 2));

        assertFalse(report.timedOut());
        assertEquals(Map.of(START, new LinkResult(0, OK, 200)), report.results());
        assertEquals(1, calls.get(START).get());
        assertEquals(1, calls.size());
    }

    @Test
    void finishesTheWholeLevelBeforeFollowingLinks() throws Exception {
        URI slow = START.resolve("/slow");
        var seedsStarted = new CountDownLatch(2);
        var fastFinished = new CountDownLatch(1);
        var releaseSlow = new CountDownLatch(1);
        var children = new AtomicInteger();
        var checker = new LinkCheckerImpl(uri -> {
            if (uri.equals(START) || uri.equals(slow)) {
                seedsStarted.countDown();
                if (uri.equals(slow)) {
                    releaseSlow.await();
                    return page("/shared");
                }
                fastFinished.countDown();
                return page("/middle");
            }
            children.incrementAndGet();
            return uri.getPath().equals("/middle") ? page("/shared") : page();
        });

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var run = executor.submit(() -> checker.check(
                    new CheckRequest("levels", List.of(START, slow), 2, TIMEOUT, 4, 4)));
            try {
                assertTrue(seedsStarted.await(2, SECONDS));
                assertTrue(fastFinished.await(2, SECONDS));
                assertEquals(0, children.get());
            } finally {
                releaseSlow.countDown();
            }
            CheckReport report = run.get(2, SECONDS);
            assertFalse(report.timedOut());
            assertEquals(4, report.results().size());
            assertEquals(new LinkResult(1, OK, 200), report.results().get(START.resolve("/shared")));
            assertEquals(2, children.get());
        }
    }

    @Test
    void concurrentChecksHaveIndependentLimitsResultsAndContext() throws Exception {
        var bothStarted = new CountDownLatch(2);
        var checker = new LinkCheckerImpl(uri -> {
            String checkId = CheckContext.CHECK_ID.get();
            if (uri.equals(START)) {
                bothStarted.countDown();
                assertTrue(bothStarted.await(2, SECONDS));
                return page("/" + checkId);
            }
            assertEquals("/" + checkId, uri.getPath());
            return page();
        });

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = executor.submit(() -> checker.check(
                    new CheckRequest("first", List.of(START), 1, TIMEOUT, 1, 1)));
            var second = executor.submit(() -> checker.check(
                    new CheckRequest("second", List.of(START), 1, TIMEOUT, 1, 1)));

            CheckReport firstReport = first.get(3, SECONDS);
            CheckReport secondReport = second.get(3, SECONDS);
            assertFalse(firstReport.timedOut());
            assertFalse(secondReport.timedOut());
            assertEquals(Set.of(START, START.resolve("/first")), firstReport.results().keySet());
            assertEquals(Set.of(START, START.resolve("/second")), secondReport.results().keySet());
        }
    }

    @Test
    void restoresOuterContextBinding() throws Exception {
        var checker = new LinkCheckerImpl(uri -> {
            assertEquals("inner", CheckContext.CHECK_ID.get());
            return page();
        });

        ScopedValue.where(CheckContext.CHECK_ID, "outer").call(() -> {
            CheckReport report = checker.check(new CheckRequest("inner", List.of(START), 0, TIMEOUT, 1, 1));
            assertFalse(report.timedOut());
            assertEquals("outer", CheckContext.CHECK_ID.get());
            return null;
        });
        assertFalse(CheckContext.CHECK_ID.isBound());
    }

    @Test
    void usesSuppliedFactoryAndASeparateThreadForEachPage() throws Exception {
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        List<URI> seeds = IntStream.range(0, 12).mapToObj(i -> START.resolve("/" + i)).toList();
        var checker = new LinkCheckerImpl(uri -> {
            assertFalse(Thread.currentThread().isVirtual());
            assertEquals("platform", CheckContext.CHECK_ID.get());
            workers.add(Thread.currentThread());
            return page();
        }, Thread.ofPlatform().factory());

        CheckReport report = checker.check(new CheckRequest("platform", seeds, 0, TIMEOUT, 3, 2));

        assertFalse(report.timedOut());
        assertEquals(seeds.size(), report.results().size());
        assertEquals(seeds.size(), workers.size());
        assertTrue(workers.stream().noneMatch(Thread::isAlive));
    }

    @Test
    void releasesBothPermitsAfterErrorsWithSerialLimits() throws Exception {
        List<URI> seeds = IntStream.range(0, 12).mapToObj(i -> START.resolve("/" + i)).toList();
        var checker = new LinkCheckerImpl(uri -> {
            int index = Integer.parseInt(uri.getPath().substring(1));
            if (index % 3 == 0) {
                throw new IOException("connection refused");
            }
            return new Page(index % 3 == 1 ? 503 : 200, List.of());
        });

        CheckReport report = checker.check(new CheckRequest("errors", seeds, 0, TIMEOUT, 1, 1));

        assertFalse(report.timedOut());
        assertEquals(seeds.size(), report.results().size());
        for (int i = 0; i < seeds.size(); i++) {
            LinkResult expected = switch (i % 3) {
                case 0 -> new LinkResult(0, LinkResult.Status.IO_ERROR, null);
                case 1 -> new LinkResult(0, LinkResult.Status.HTTP_ERROR, 503);
                default -> new LinkResult(0, OK, 200);
            };
            assertEquals(expected, report.results().get(seeds.get(i)));
        }
    }

    @Test
    void deadlineIsSharedByAllLevels() throws Exception {
        var interrupted = new AtomicInteger();
        var checker = new LinkCheckerImpl(uri -> {
            try {
                Thread.sleep(200);
            } catch (InterruptedException error) {
                interrupted.incrementAndGet();
                throw error;
            }
            return uri.equals(START) ? page("/one") : page("/two");
        });

        CheckReport report = checker.check(
                new CheckRequest("deadline", List.of(START), 2, Duration.ofMillis(550), 2, 2));

        assertTrue(report.timedOut());
        assertEquals(Map.of(START, new LinkResult(0, OK, 200),
                START.resolve("/one"), new LinkResult(1, OK, 200)), report.results());
        assertEquals(1, interrupted.get());
    }

    @Test
    void timeoutDrainsPermitWaitersAndWaitsForCleanupWithoutRecordingLateErrors() throws Exception {
        var cleanupStarted = new CountDownLatch(1);
        var releaseCleanup = new CountDownLatch(1);
        var neverReleased = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var workers = new ConcurrentLinkedQueue<Thread>();
        ThreadFactory factory = task -> {
            Thread thread = Thread.ofVirtual().unstarted(task);
            workers.add(thread);
            return thread;
        };
        var checker = new LinkCheckerImpl(uri -> {
            calls.incrementAndGet();
            try {
                neverReleased.await();
                return page();
            } catch (InterruptedException error) {
                cleanupStarted.countDown();
                releaseCleanup.await();
                throw new IOException("cancelled", error);
            }
        }, factory);
        List<URI> seeds = List.of(START, START.resolve("/queued"),
                URI.create("https://api.example/"), URI.create("https://help.example/"));

        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var run = executor.submit(() -> checker.check(
                    new CheckRequest("cleanup", seeds, 0, Duration.ofMillis(500), 1, 1)));
            try {
                assertTrue(cleanupStarted.await(2, SECONDS));
                assertFalse(run.isDone());
            } finally {
                releaseCleanup.countDown();
                neverReleased.countDown();
            }
            CheckReport report = run.get(2, SECONDS);
            assertTrue(report.timedOut());
            assertTrue(report.results().isEmpty());
            assertEquals(1, calls.get());
            assertEquals(seeds.size(), workers.size());
            assertTrue(workers.stream().noneMatch(Thread::isAlive));
        }
    }

    @Test
    void interruptDuringTimeoutCleanupTakesPriority() throws Exception {
        var cleanupStarted = new CountDownLatch(1);
        var releaseCleanup = new CountDownLatch(1);
        var neverReleased = new CountDownLatch(1);
        var checker = new LinkCheckerImpl(uri -> {
            try {
                neverReleased.await();
                return page();
            } finally {
                cleanupStarted.countDown();
                releaseCleanup.await();
            }
        });
        var outcome = new CompletableFuture<Throwable>();
        Thread owner = Thread.ofVirtual().start(() -> {
            try {
                checker.check(new CheckRequest("priority", List.of(START), 0, Duration.ofMillis(300), 1, 1));
                outcome.complete(null);
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });

        try {
            assertTrue(cleanupStarted.await(2, SECONDS));
            owner.interrupt();
            assertFalse(outcome.isDone());
        } finally {
            releaseCleanup.countDown();
            neverReleased.countDown();
            owner.join(Duration.ofSeconds(2));
        }
        assertInstanceOf(InterruptedException.class, outcome.get(2, SECONDS));
        assertFalse(owner.isAlive());
    }

    @Test
    void interruptStopsActiveRequestsAndBothKindsOfPermitWaiters() throws Exception {
        var allCreated = new CountDownLatch(4);
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var workers = new ConcurrentLinkedQueue<Thread>();
        ThreadFactory factory = task -> {
            Thread thread = Thread.ofVirtual().unstarted(task);
            workers.add(thread);
            allCreated.countDown();
            return thread;
        };
        var checker = new LinkCheckerImpl(uri -> {
            started.countDown();
            release.await();
            return page();
        }, factory);
        List<URI> seeds = List.of(START, START.resolve("/queued"),
                URI.create("https://api.example/"), URI.create("https://help.example/"));
        var outcome = new CompletableFuture<Throwable>();
        Thread owner = Thread.ofVirtual().start(() -> {
            try {
                checker.check(new CheckRequest("interrupt", seeds, 0, TIMEOUT, 1, 1));
                outcome.complete(null);
            } catch (Throwable error) {
                outcome.complete(error);
            }
        });

        try {
            assertTrue(allCreated.await(2, SECONDS));
            assertTrue(started.await(2, SECONDS));
            owner.interrupt();
            assertInstanceOf(InterruptedException.class, outcome.get(2, SECONDS));
            assertTrue(workers.stream().noneMatch(Thread::isAlive));
        } finally {
            release.countDown();
            owner.join(Duration.ofSeconds(2));
        }
        assertFalse(owner.isAlive());
    }

    private static Page page(String... links) {
        return new Page(200, Arrays.stream(links).map(URI::create).toList());
    }
}
