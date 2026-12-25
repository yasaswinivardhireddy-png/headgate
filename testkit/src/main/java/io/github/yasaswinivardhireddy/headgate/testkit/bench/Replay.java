package io.github.yasaswinivardhireddy.headgate.testkit.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.model.State;
import io.github.yasaswinivardhireddy.headgate.testkit.Ads;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.World;
import io.github.yasaswinivardhireddy.headgate.testkit.sim.World.Trouble;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.LongStream;

/**
 * A month of ad data in which some hours are corrected later, sometimes days later. Compares what it costs to rebuild only
 * what changed with the usual alternative: build everything once, and again in each of the next two nights.
 *
 * <pre>java -cp ... Replay results/replay.json</pre>
 */
public final class Replay {

    private static final LocalDate FIRST = LocalDate.of(2026, 11, 1);
    private static final int DAYS = 30;
    private static final int LIMIT = 400;
    private static final int NIGHTS = 3;
    private static final double MEAN_DELAY_HOURS = 18;
    private static final int MONTHS = 20;

    /** What the jobs take. Assumptions, and the same for both. */
    private static final Map<String, Duration> DURATIONS = Map.of("ads.valid_clicks", Duration.ofMinutes(4),
            "ads.campaign_daily", Duration.ofMinutes(30), "ads.billing_daily", Duration.ofMinutes(5));

    private static final List<Dataset> DATASETS = List.of(
            Ads.source("ads.impressions", Grain.HOUR, FIRST.minusDays(1)), Ads.source("ads.clicks", Grain.HOUR, FIRST.minusDays(1)),
            built("ads.valid_clicks", "traffic", Grain.HOUR, 16, new Input("ads.clicks", 1, 0), new Input("ads.impressions", 1, 0)),
            built("ads.campaign_daily", "measurement", Grain.DAY, 64, new Input("ads.impressions", 0, 0),
                    new Input("ads.valid_clicks", 0, 1)),
            built("ads.billing_daily", "billing", Grain.DAY, 16, new Input("ads.campaign_daily", 0, 0)));

    private Replay() {
    }

    private static Dataset built(String id, String owner, Grain grain, int vcpu, Input... inputs) {
        return new Dataset(id, owner, grain, "at", 180, FIRST, List.of(), new Build(List.of(inputs), Ads.JAR, "Job", vcpu, 3, 60));
    }

    public static void main(String[] args) throws Exception {
        List<Map<String, Object>> results = new ArrayList<>();
        for (double corrected : new double[] {0, 0.005, 0.01, 0.02, 0.05}) {
            results.add(average(corrected));
        }
        String json = new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(results);
        System.out.println(json);
        Files.createDirectories(Path.of(args[0]).toAbsolutePath().getParent());
        Files.writeString(Path.of(args[0]), json + "\n");
    }

    private record Month(int corrections, int missedByNights, long jobs, double vcpuHours) {
    }

    private static Map<String, Object> average(double corrected) {
        List<Month> months = LongStream.range(0, MONTHS).parallel().mapToObj(seed -> month(corrected, seed)).toList();
        double vcpuHours = months.stream().mapToDouble(Month::vcpuHours).average().orElseThrow();
        double once = 0;
        for (Dataset dataset : DATASETS.subList(2, DATASETS.size())) {
            long periods = DAYS * (dataset.grain() == Grain.HOUR ? 24L : 1L);
            once += periods * dataset.build().vcpu() * DURATIONS.get(dataset.id()).toMinutes() / 60.0;
        }
        double corrections = months.stream().mapToInt(Month::corrections).sum();
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("hours_corrected_later", corrected);
        result.put("corrections_per_month", corrections / MONTHS);
        result.put("jobs", Math.round(months.stream().mapToLong(Month::jobs).average().orElseThrow()));
        result.put("vcpu_hours", Math.round(vcpuHours));
        result.put("vcpu_hours_three_nights", Math.round(once * NIGHTS));
        result.put("saved_percent", Math.round(100 - 100 * vcpuHours / (once * NIGHTS)));
        result.put("corrections_missed_by_three_nights_percent",
                corrections == 0 ? 0 : Math.round(1000 * months.stream().mapToInt(Month::missedByNights).sum() / corrections) / 10.0);
        return result;
    }

    private static Month month(double corrected, long seed) {
        Random random = new Random(seed);
        World world = new World(DATASETS, LIMIT, FIRST.minusDays(1).atStartOfDay().toInstant(ZoneOffset.UTC), Trouble.NONE, seed,
                dataset -> DURATIONS.get(dataset.id()));
        int corrections = 0;
        int missed = 0;
        for (Dataset source : DATASETS.subList(0, 2)) {
            for (Period period : source.firstPeriod().to(Period.parse(FIRST.plusDays(DAYS) + "T00")).toList()) {
                PartitionId id = new PartitionId(source.id(), period);
                Instant at = period.completeAt().plusSeconds(random.nextInt(900));
                world.at(at, () -> world.arrive(id, random.nextLong(), false));
                if (random.nextDouble() < corrected) {
                    corrections++;
                    Instant later = at.plusSeconds((long) (-Math.log(1 - random.nextDouble()) * MEAN_DELAY_HOURS * 3600));
                    world.at(later, () -> world.arrive(id, random.nextLong(), false));
                    // The last night in which this day is read again.
                    Instant lastNight = period.start().toLocalDate().plusDays(NIGHTS).atTime(3, 0).toInstant(ZoneOffset.UTC);
                    missed += later.isAfter(lastNight) ? 1 : 0;
                }
            }
        }
        world.settle();
        List<Partition> stale = world.outdated();
        if (!stale.isEmpty() || world.store.all().stream().anyMatch(partition -> partition.state() != State.AVAILABLE)) {
            throw new AssertionError("Not everything is up to date: " + stale);
        }
        return new Month(corrections, missed, world.jobsStarted(), world.vcpuHours());
    }
}