package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.Catalog;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.port.Counts;
import io.github.yasaswinivardhireddy.headgate.port.Hints;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import io.github.yasaswinivardhireddy.headgate.port.Progress;
import io.github.yasaswinivardhireddy.headgate.port.SparkJobs;
import io.github.yasaswinivardhireddy.headgate.port.SparkJobs.SparkJob;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.port.Store.Capacity;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.OptionalDouble;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Moves partitions towards being available, one step at a time. Events only say <em>which</em> partition to look at. What to
 * do follows from the stored state and from asking EMR, Athena and Iceberg, so lost, repeated or late events do no harm.
 *
 * <p>Every step first acts and then saves, and every action can be repeated, because it carries the token of the build. A
 * crash between the two therefore just means that the next look does the step again.
 */
public final class Controller {

    private static final int CHECK_ATTEMPTS = 5;
    private static final int COMPARED_PERIODS = 7;
    private static final int NEEDED_PERIODS = 3;
    private static final Duration OLD = Duration.ofDays(1);

    private final Supplier<Catalog> catalog;
    private final Store store;
    private final Hints hints;
    private final SparkJobs spark;
    private final Counts counts;
    private final Lake lake;
    private final Timing timing;
    private final Clock clock;
    private final BiConsumer<Partition, Partition> observer;

    /** @param observer sees every change, as the partition before and after it. For metrics */
    public Controller(Supplier<Catalog> catalog, Store store, Hints hints, SparkJobs spark, Counts counts, Lake lake,
                      Timing timing, Clock clock, BiConsumer<Partition, Partition> observer) {
        this.catalog = catalog;
        this.store = store;
        this.hints = hints;
        this.spark = spark;
        this.counts = counts;
        this.lake = lake;
        this.timing = timing;
        this.clock = clock;
        this.observer = observer;
    }

    /** Takes a partition as far as it can go right now. Safe to call at any time, from any instance, any number of times. */
    public void look(PartitionId id) {
        boolean again = true;
        while (again) {
            try {
                again = step(id);
            } catch (Store.Conflict e) {
                // Another instance was faster. Look at what it left.
            }
        }
    }

    /** Returns whether there may be more to do. */
    private boolean step(PartitionId id) {
        Catalog all = catalog.get();
        Dataset dataset = all.find(id.dataset()).orElse(null);
        if (dataset == null) {
            return false;
        }
        Partition now = store.find(id).orElseGet(() -> Partition.unknown(id));
        if (now.announce()) {
            Collection<PartitionId> dependents = all.dependents(id);
            if (!dependents.isEmpty()) {
                hints.send(dependents);
            }
            save(now, d -> {
                d.announce = false;
                d.lookAt = now.state().isBusy() ? now.lookAt() : null;
            });
            return true;
        }
        return switch (now.state()) {
            case STARTING -> start(dataset, now);
            case RUNNING -> follow(dataset, now);
            case CHECKING -> judge(dataset, now);
            case WAITING, QUEUED, AVAILABLE, BLOCKED, FAILED -> {
                boolean isPlanned = dataset.isBuiltHere() && plan(all, dataset, now);
                if (!isPlanned && now.lookAt() != null) {
                    save(now, d -> d.lookAt = null); // Nothing to do, so nothing to look after.
                }
                yield false;
            }
        };
    }

    /** Queues a build when the inputs are complete and differ from what the partition was last built from. True if so. */
    private boolean plan(Catalog all, Dataset dataset, Partition now) {
        if (now.id().period().compareTo(dataset.firstPeriod()) < 0) {
            return false;
        }
        List<PartitionId> needed = all.inputs(now.id());
        Map<PartitionId, Partition> inputs = store.find(needed);
        SortedMap<String, String> versions = new TreeMap<>();
        for (PartitionId id : needed) {
            Partition input = inputs.get(id);
            if (input == null || !input.isAvailable()) {
                return false; // It announces itself when it arrives.
            }
            versions.put(id.toString(), input.versionAndSnapshot());
        }
        if (now.state() == State.QUEUED) {
            if (!versions.equals(now.buildingFrom()) || now.forced() || now.lookAt() != null) {
                save(now, d -> {
                    d.buildingFrom = versions;
                    d.forced = false; // It is about to be built anyway.
                    d.lookAt = null;
                });
            }
            return true;
        }
        boolean isUpToDate = now.isAvailable() && versions.equals(now.builtFrom());
        boolean wasTried = (now.state() == State.BLOCKED || now.state() == State.FAILED) && versions.equals(now.buildingFrom());
        if ((isUpToDate || wasTried) && !now.forced()) {
            return false;
        }
        if (now.isAvailable() && !now.forced() && inputs.values().stream().anyMatch(input -> input.state().isBusy())) {
            return false; // Readers have a version. Building before that input is finished would be wasted work.
        }
        Instant due = dataset.due(now.id().period());
        save(now, d -> {
            d.state = State.QUEUED;
            d.buildingFrom = versions;
            d.attempt = 0;
            d.vcpu = dataset.build().vcpu();
            d.lane = now.forced() || due.plus(OLD).isBefore(clock.instant()) ? Dispatcher.BACKFILL : dataset.owner();
            d.forced = false;
            d.dueAt = due;
            d.queuedAt = clock.instant();
            d.notBefore = null;
            d.lookAt = null;
        });
        return true;
    }

    private boolean start(Dataset dataset, Partition now) {
        SparkJob job = new SparkJob(now.token(), now.id() + " build " + now.build(), dataset.build().jar(),
                dataset.build().mainClass(), arguments(now), now.vcpu(), dataset.build().timeoutMinutes());
        String run;
        try {
            run = spark.start(job);
        } catch (SparkJobs.Refused e) {
            return fail(now, "EMR refused the job: " + e.getMessage());
        }
        save(now, d -> {
            d.state = State.RUNNING;
            d.jobRun = run;
            d.lookAt = clock.instant().plus(timing.run());
        });
        return false;
    }

    /** Names the snapshot of every input, so that the job reads exactly the versions that are recorded here. */
    static List<String> arguments(Partition now) {
        SortedMap<String, List<String>> periods = new TreeMap<>();
        now.buildingFrom().forEach((id, version) -> {
            PartitionId input = PartitionId.parse(id);
            String snapshot = version.substring(version.indexOf('@') + 1);
            periods.computeIfAbsent(input.dataset() + "@" + snapshot, key -> new ArrayList<>()).add(input.period().toString());
        });
        List<String> arguments = new ArrayList<>(List.of("--output", now.id().dataset(), "--period",
                now.id().period().toString(), "--token", now.token()));
        periods.forEach((source, list) -> {
            arguments.add("--input");
            arguments.add(source + "=" + String.join(",", list));
        });
        return arguments;
    }

    private boolean follow(Dataset dataset, Partition now) {
        Progress<Void> run = spark.look(now.jobRun());
        switch (run.status()) {
            case ACTIVE -> {
                return false;
            }
            case FAILED -> {
                return retry(dataset, now, run.message());
            }
            case SUCCEEDED -> { }
        }
        String staged = lake.staged(dataset.id(), now.token()).orElse(null);
        if (staged == null) {
            return retry(dataset, now, "The job succeeded but wrote nothing.");
        }
        save(now, d -> {
            d.state = State.CHECKING;
            d.staged = staged;
            d.buildSeconds = (int) Duration.between(now.startedAt(), clock.instant()).toSeconds();
            d.lookAt = clock.instant().plus(timing.check());
        }, Capacity.release(now.lane(), now.vcpu()));
        return true;
    }

    private boolean judge(Dataset dataset, Partition now) {
        if (dataset.checks().isEmpty() || now.accepted()) {
            return publish(dataset, now);
        }
        if (now.query() == null) {
            String query = counts.start(now.token() + "-" + now.queries(), dataset, now.id().period(), now.staged());
            save(now, d -> {
                d.query = query;
                d.queries++;
                d.lookAt = clock.instant().plus(timing.check());
            });
            return false;
        }
        Progress<List<Long>> result = counts.look(now.query());
        return switch (result.status()) {
            case ACTIVE -> false;
            case FAILED -> {
                if (now.queries() >= CHECK_ATTEMPTS) {
                    yield fail(now, "The checks could not run: " + result.message());
                }
                save(now, d -> {
                    d.query = null;
                    d.lookAt = clock.instant().plus(pause(now.queries()));
                });
                yield false; // Athena may have a bad moment. The sweeper comes back later.
            }
            case SUCCEEDED -> {
                List<String> problems = Checks.problems(dataset, result.result(), usualRows(now.id()));
                yield problems.isEmpty() ? publish(dataset, now) : rest(now, State.BLOCKED, problems);
            }
        };
    }

    private boolean publish(Dataset dataset, Partition now) {
        Lake.Published published;
        try {
            published = dataset.isBuiltHere() ? lake.publish(dataset, now.id().period(), now.token())
                    : lake.describe(dataset, now.id().period(), now.staged());
        } catch (Lake.Outdated e) {
            return retry(dataset, now, e.getMessage());
        }
        save(now, d -> {
            d.state = State.AVAILABLE;
            d.version++;
            d.snapshot = published.snapshot();
            d.rows = published.rows();
            d.bytes = published.bytes();
            d.files = published.files();
            d.builtFrom = now.buildingFrom();
            d.publishedAt = clock.instant();
            d.firstAt = d.firstAt == null ? d.publishedAt : d.firstAt;
            d.accepted = false;
            d.problems = List.of();
            d.announce = true;
            d.lookAt = clock.instant().plus(timing.announce());
        });
        return true;
    }

    private boolean retry(Dataset dataset, Partition now, String reason) {
        if (now.attempt() >= dataset.build().maxAttempts()) {
            return fail(now, reason);
        }
        save(now, d -> {
            d.state = State.QUEUED;
            d.problems = List.of(reason);
            d.queuedAt = clock.instant();
            d.notBefore = clock.instant().plus(pause(now.attempt()));
            d.lookAt = null;
        }, held(now));
        return false;
    }

    /** Twice as long after every failure. */
    private Duration pause(int failures) {
        return timing.retry().multipliedBy(1L << Math.min(failures - 1, 6));
    }

    private boolean fail(Partition now, String reason) {
        return rest(now, State.FAILED, List.of(reason));
    }

    /** Dependents may have waited for this build to finish, so they hear about it even though there is no new version. */
    private boolean rest(Partition now, State state, List<String> problems) {
        save(now, d -> {
            d.state = state;
            d.problems = problems;
            d.announce = true;
            d.lookAt = clock.instant().plus(timing.announce());
        }, held(now));
        return true;
    }

    private static Capacity held(Partition now) {
        return now.state().holdsCapacity() ? Capacity.release(now.lane(), now.vcpu()) : Capacity.UNCHANGED;
    }

    /** Hours are compared with the same hour of the days before, because traffic follows the time of day. */
    private OptionalDouble usualRows(PartitionId id) {
        int step = id.period().grain() == Grain.HOUR ? 24 : 1;
        List<PartitionId> earlier = IntStream.rangeClosed(1, COMPARED_PERIODS)
                .mapToObj(n -> new PartitionId(id.dataset(), id.period().plus((long) -n * step))).toList();
        LongSummaryStatistics rows = store.find(earlier).values().stream().filter(Partition::isAvailable)
                .mapToLong(Partition::rows).summaryStatistics();
        return rows.getCount() < NEEDED_PERIODS ? OptionalDouble.empty() : OptionalDouble.of(rows.getAverage());
    }

    private void save(Partition before, Consumer<Partition.Draft> change) {
        save(before, change, Capacity.UNCHANGED);
    }

    private void save(Partition before, Consumer<Partition.Draft> change, Capacity capacity) {
        observer.accept(before, store.save(before.with(change), capacity));
    }
}
