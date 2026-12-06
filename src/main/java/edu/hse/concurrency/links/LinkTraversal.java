package edu.hse.concurrency.links;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.StructuredTaskScope;
import java.util.concurrent.ThreadFactory;

final class LinkTraversal {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;
    private final CheckRequest request;
    private final long deadline;
    private final Semaphore requests;
    private final Map<String, Semaphore> hosts = new HashMap<>();
    private final Map<URI, LinkResult> results = new ConcurrentHashMap<>();

    LinkTraversal(PageFetcher fetcher, ThreadFactory threadFactory, CheckRequest request, long deadline) {
        this.fetcher = fetcher;
        this.threadFactory = threadFactory;
        this.request = request;
        this.deadline = deadline;
        requests = new Semaphore(request.maxConcurrentRequests());
    }

    CheckReport check() throws InterruptedException {
        List<URI> frontier = request.startUris();
        var visited = new HashSet<>(frontier);
        int depth = 0;
        try {
            while (!frontier.isEmpty()) {
                checkInterrupted();
                if (expired()) {
                    return report(true);
                }
                Map<URI, Page> pages = new ConcurrentHashMap<>();
                if (!checkLevel(frontier, depth, pages)) {
                    return report(true);
                }
                if (depth == request.maxDepth()) {
                    return report(false);
                }
                frontier = new ArrayList<>();
                for (var entry : pages.entrySet()) {
                    for (URI link : entry.getValue().links()) {
                        checkInterrupted();
                        if (expired()) {
                            return report(true);
                        }
                        var next = PageUris.follow(entry.getKey(), link);
                        if (next.isPresent() && visited.add(next.get())) {
                            frontier.add(next.get());
                        }
                    }
                }
                depth++;
            }
        } catch (StructuredTaskScope.TimeoutException ignored) {
            return report(true);
        }
        return report(false);
    }

    private boolean checkLevel(List<URI> frontier, int depth, Map<URI, Page> pages)
            throws InterruptedException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            return false;
        }
        int completed = results.size();
        try (var scope = StructuredTaskScope.open(StructuredTaskScope.Joiner.<Void>awaitAll(),
                configuration -> configuration.withThreadFactory(threadFactory)
                        .withTimeout(Duration.ofNanos(remaining)))) {
            for (URI uri : frontier) {
                if (scope.isCancelled() || Thread.currentThread().isInterrupted() || expired()) {
                    break;
                }
                Semaphore host = hosts.computeIfAbsent(uri.getHost(),
                        ignored -> new Semaphore(request.maxRequestsPerHost()));
                scope.fork(() -> {
                    fetch(uri, depth, host, pages);
                    return null;
                });
            }
            scope.join();
        }
        checkInterrupted();
        return results.size() - completed == frontier.size();
    }

    private void fetch(URI uri, int depth, Semaphore host, Map<URI, Page> pages)
            throws InterruptedException {
        host.acquire();
        try {
            requests.acquire();
            try {
                if (expired()) {
                    return;
                }
                try {
                    Page page = fetcher.fetch(uri);
                    if (!expired()) {
                        boolean successful = page.statusCode() >= 200 && page.statusCode() < 300;
                        results.put(uri, new LinkResult(depth,
                                successful ? LinkResult.Status.OK : LinkResult.Status.HTTP_ERROR,
                                page.statusCode()));
                        if (successful && depth < request.maxDepth()) {
                            pages.put(uri, page);
                        }
                    }
                } catch (IOException ignored) {
                    if (!expired()) {
                        results.put(uri, new LinkResult(depth, LinkResult.Status.IO_ERROR, null));
                    }
                }
            } finally {
                requests.release();
            }
        } finally {
            host.release();
        }
    }

    private boolean expired() {
        return System.nanoTime() - deadline >= 0;
    }

    private void checkInterrupted() throws InterruptedException {
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
    }

    private CheckReport report(boolean timedOut) throws InterruptedException {
        checkInterrupted();
        CheckReport report = new CheckReport(timedOut, results);
        checkInterrupted();
        return report;
    }
}
