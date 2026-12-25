package io.github.yasaswinivardhireddy.headgate.control;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yasaswinivardhireddy.headgate.model.Partition;
import io.github.yasaswinivardhireddy.headgate.model.PartitionId;
import io.github.yasaswinivardhireddy.headgate.model.State;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FairShareTest {

    private static final Instant NOW = Instant.parse("2026-12-24T12:00:00Z");

    private static Partition job(String name, int vcpu, int dueInMinutes) {
        return job(name, vcpu, dueInMinutes, 0);
    }

    private static Partition job(String name, int vcpu, int dueInMinutes, int waitedMinutes) {
        return Partition.unknown(PartitionId.parse("ads." + name + "/2026-12-24")).with(d -> {
            d.state = State.QUEUED;
            d.vcpu = vcpu;
            d.dueAt = NOW.plus(Duration.ofMinutes(dueInMinutes));
            d.queuedAt = NOW.minus(Duration.ofMinutes(waitedMinutes));
        });
    }

    private static List<String> pick(Map<String, List<Partition>> lanes, Map<String, Integer> inUse, int limit) {
        return FairShare.pick(lanes, inUse, limit, Duration.ofMinutes(10), NOW).stream()
                .map(partition -> partition.id().dataset().substring(4)).toList();
    }

    @Test
    void takesTurnsBetweenTeams() {
        assertThat(pick(Map.of("ads", List.of(job("a1", 10, 1), job("a2", 10, 2), job("a3", 10, 3)),
                "billing", List.of(job("b1", 10, 30), job("b2", 10, 40))), Map.of(), 40)).containsExactly("a1", "b1", "a2", "b2");
        assertThat(pick(Map.of("ads", List.of(job("a1", 10, 1)), "billing", List.of(job("b1", 10, 30))), Map.of("ads", 20), 30))
                .containsExactly("b1");
    }

    @Test
    void letsSmallJobsOvertakeALargeOneOnlyForAWhile() {
        assertThat(pick(Map.of("ads", List.of(job("large", 50, 1, 5)), "billing", List.of(job("small", 10, 9))), Map.of("x", 60), 100))
                .containsExactly("small");
        assertThat(pick(Map.of("ads", List.of(job("large", 50, 1, 11)), "billing", List.of(job("small", 10, 9))), Map.of("x", 60), 100))
                .isEmpty();
    }

    @Test
    void givesBackfillsWhatIsLeft() {
        List<Partition> backfill = List.of(job("old1", 20, -9), job("old2", 20, -8), job("old3", 20, -7));

        assertThat(pick(Map.of("backfill", backfill), Map.of(), 80)).containsExactly("old1", "old2");
        assertThat(pick(Map.of("backfill", backfill, "ads", List.of(job("a1", 60, 1))), Map.of(), 80)).containsExactly("a1", "old1");
        assertThat(pick(Map.of("backfill", List.of(job("huge", 70, -9))), Map.of(), 80)).as("the only one may take more than half")
                .containsExactly("huge");
    }

    @Test
    void waitsBeforeItTriesAgain() {
        Partition failed = job("a1", 10, 1).with(d -> d.notBefore = NOW.plusSeconds(1));

        assertThat(pick(Map.of("ads", List.of(failed, job("a2", 10, 2))), Map.of(), 100)).containsExactly("a2");
    }
}
