package io.github.yasaswinivardhireddy.headgate.service.work;

import io.github.yasaswinivardhireddy.headgate.control.Controller;
import io.github.yasaswinivardhireddy.headgate.control.Dispatcher;
import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.monitor.Inspector;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Starts queued builds. Every instance does so as soon as it has queued one or has set capacity free, so nothing waits for
 * the next round. One of them, the leader, also comes back regularly: for builds that had to wait before their next attempt,
 * for overdue work, and to measure health.
 */
public final class Leader implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Leader.class);
    private static final int STARTS = 16;

    private final Dispatcher dispatcher;
    private final Controller controller;
    private final Supplier<Catalog> catalog;
    private final Store store;
    private final Inspector inspector;
    private final Metrics metrics;
    private final ExecutorService workers = Executors.newFixedThreadPool(STARTS);
    private final ExecutorService starter = Executors.newSingleThreadExecutor();
    private final AtomicBoolean isRequested = new AtomicBoolean();
    private volatile boolean leads;

    public Leader(Dispatcher dispatcher, Controller controller, Supplier<Catalog> catalog, Store store, Inspector inspector,
                  Metrics metrics) {
        this.dispatcher = dispatcher;
        this.controller = controller;
        this.catalog = catalog;
        this.store = store;
        this.inspector = inspector;
        this.metrics = metrics;
    }

    /** Sees every change that the controller makes. */
    public void changed(Partition before, Partition after) {
        boolean isNew = after.state() == State.QUEUED && before.state() != State.QUEUED;
        boolean setsCapacityFree = before.state().holdsCapacity() && !after.state().holdsCapacity();
        if ((isNew || setsCapacityFree) && isRequested.compareAndSet(false, true)) {
            starter.execute(() -> {
                isRequested.set(false); // Whatever is queued from now on asks for another round.
                try {
                    dispatch();
                } catch (RuntimeException e) {
                    LOG.warn("Could not start anything. The leader will try again.", e);
                }
            });
        }
    }

    @Scheduled(fixedDelayString = "${headgate.poll-millis}")
    void work() {
        leads = dispatcher.leads();
        if (leads) {
            dispatch();
            dispatcher.sweep();
        }
    }

    @Scheduled(fixedRateString = "${headgate.inspect-millis:60000}")
    void inspect() {
        if (leads) {
            catalog.get().all().forEach(dataset -> metrics.health(inspector.inspect(dataset)));
            metrics.capacity(store.capacityInUse());
        }
    }

    /** One round at a time. More of them would only compete for the same builds. */
    private synchronized void dispatch() {
        dispatcher.dispatch().forEach(id -> workers.execute(() -> look(id)));
    }

    private void look(PartitionId id) {
        try {
            controller.look(id);
        } catch (RuntimeException e) {
            LOG.warn("Could not start {}. The sweeper will try again.", id, e);
        }
    }

    @Override
    public void close() {
        starter.close();
        workers.close();
    }
}