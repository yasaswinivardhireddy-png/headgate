package io.github.yasaswinivardhireddy.headgate.testkit;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.World;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.World.Trouble;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

/** Whatever goes wrong on the way, the lake ends up as if nothing had. */
class SimulationTest {

    private static final LocalDate FIRST = LocalDate.of(2026, 12, 20);
    private static final Instant START = FIRST.atStartOfDay().toInstant(ZoneOffset.UTC);
    private static final int LIMIT = 64;
    private static final int TIGHT = 40; // The largest job needs 32.

    private static final List<Dataset> ADS = Ads.datasets(FIRST);

    /** Data with delays, corrections and bad deliveries. The first day only serves as input. */
    private static World world(int days, Trouble trouble, long seed) {
        Random random = new Random(seed);
        boolean isBackfill = seed % 3 == 0; // Everything arrives at once.
        World world = new World(ADS, isBackfill ? TIGHT : LIMIT, START, trouble, seed, dataset -> Duration.ofMinutes(3));
        for (Dataset dataset : ADS) {
            if (dataset.isBuiltHere()) {
                continue;
            }
            Period last = Period.containing(dataset.grain(), FIRST.plusDays(days).atTime(1, 0)); // Clicks may come two hours later.
            dataset.firstPeriod().to(last)
                    .forEach(period -> {
                        PartitionId id = new PartitionId(dataset.id(), period);
                        Instant at = isBackfill ? START.plusSeconds(random.nextInt(600))
                                : period.completeAt().plusSeconds(random.nextInt(3600));
                        if (random.nextInt(10) == 0) {
                            world.at(at, () -> world.arrive(id, random.nextLong(), true));
                            at = at.plus(Duration.ofHours(random.nextInt(5)));
                        }
                        world.at(at, () -> world.arrive(id, random.nextLong(), false));
                        if (random.nextInt(5) == 0) {
                            world.at(at.plus(Duration.ofHours(random.nextInt(30))), () -> world.arrive(id, random.nextLong(), false));
                        }
                    });
        }
        return world;
    }

    private static void runAndVerify(World world, String label) {
        world.settle();
        assertThat(world.outdated()).as(label).isEmpty();
        world.calmDown();
        for (int i = 0; i < 5; i++) { // What people do about failures.
            for (Partition partition : List.copyOf(world.store.all())) {
                boolean isBuiltHere = world.catalog().find(partition.id().dataset()).orElseThrow().isBuiltHere();
                if (isBuiltHere && (partition.state() == State.BLOCKED || partition.state() == State.FAILED)) {
                    world.rebuild(partition.id());
                } else if (partition.state() == State.FAILED) {
                    world.announceAgain(partition.id());
                }
            }
            world.settle();
        }
        List<String> problems = Verdict.of(world);
        assertThat(problems).as(label).isEmpty();
    }

    @Test
    void worksWhenNothingGoesWrong() {
        World world = world(3, Trouble.NONE, 1);
        runAndVerify(world, "no trouble");

        assertThat(world.jobsStarted()).isGreaterThan(50);
        assertThat(world.mostVcpu()).isLessThanOrEqualTo(LIMIT);
    }

    /** Kills an instance at every single call to the outside, once before and once after it. */
    @Test
    void survivesACrashAtEveryPoint() {
        World calm = world(2, Trouble.NONE, 1);
        calm.settle();
        long calls = calm.calls();

        LongStream.rangeClosed(1, calls).parallel().forEach(call -> {
            for (boolean after : new boolean[] {false, true}) {
                World world = world(2, Trouble.crashAt(call, after), 1);
                runAndVerify(world, "crash " + (after ? "after" : "before") + " call " + call);
                assertThat(world.crashes()).isEqualTo(1);
            }
        });
        report("Survived a crash at each of %,d points%n", calls * 2);
    }

    /** Everything at once: lost and repeated events, failing jobs and queries, crashes, and instances that interleave. */
    @Test
    void survivesTroubleOfEveryKind() {
        long[] totals = LongStream.range(0, Long.getLong("worlds", 500)).parallel().mapToObj(seed -> {
            World world = world(3, Trouble.PLENTY, seed);
            runAndVerify(world, "seed " + seed);
            return new long[] {1, world.jobsStarted(), world.crashes()};
        }).reduce(new long[3], (a, b) -> new long[] {a[0] + b[0], a[1] + b[1], a[2] + b[2]});
        report("Survived %,d simulated lakes with %,d jobs and %,d crashes%n", totals[0], totals[1], totals[2]);
    }

    private static synchronized void report(String text, Object... values) {
        try {
            Files.writeString(Path.of("target/simulation.txt"), String.format(Locale.ROOT, text, values), StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Compares the lake with what a build from scratch would give. */
    private static final class Verdict {

        static List<String> of(World world) {
            List<String> problems = new ArrayList<>();
            for (Dataset dataset : world.catalog().all()) {
                dataset.firstPeriod().to(new Period(dataset.grain(), FIRST.plusDays(3).atStartOfDay())).forEach(period -> {
                    PartitionId id = new PartitionId(dataset.id(), period);
                    Partition partition = world.store.find(id).orElse(Partition.unknown(id));
                    if (partition.announce() || partition.lookAt() != null || partition.state().isBusy()) {
                        problems.add(id + " is not at rest: " + partition);
                    }
                    problems.addAll(world.differences(id));
                });
            }
            if (world.store.capacityInUse().values().stream().anyMatch(vcpu -> vcpu != 0)) {
                problems.add("capacity was not given back: " + world.store.capacityInUse());
            }
            return problems;
        }
    }
}
