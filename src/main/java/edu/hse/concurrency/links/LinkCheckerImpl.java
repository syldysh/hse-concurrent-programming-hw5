package edu.hse.concurrency.links;

import java.util.Objects;
import java.util.concurrent.ThreadFactory;

public class LinkCheckerImpl implements LinkChecker {

    private final PageFetcher fetcher;
    private final ThreadFactory threadFactory;

    public LinkCheckerImpl(PageFetcher fetcher) {
        this(fetcher, Thread.ofVirtual().factory());
    }

    public LinkCheckerImpl(PageFetcher fetcher, ThreadFactory threadFactory) {
        this.fetcher = Objects.requireNonNull(fetcher, "fetcher");
        this.threadFactory = Objects.requireNonNull(threadFactory, "threadFactory");
    }

    @Override
    public CheckReport check(CheckRequest request) throws InterruptedException {
        long started = System.nanoTime();
        Objects.requireNonNull(request, "request");
        if (Thread.interrupted()) {
            throw new InterruptedException();
        }
        long deadline = started + request.timeout().toNanos();
        return ScopedValue.where(CheckContext.CHECK_ID, request.checkId()).call(
                () -> new LinkTraversal(fetcher, threadFactory, request, deadline).check());
    }
}
