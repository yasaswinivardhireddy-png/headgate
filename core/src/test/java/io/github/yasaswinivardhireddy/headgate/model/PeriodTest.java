package io.github.yasaswinivardhireddy.headgate.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import org.junit.jupiter.api.Test;

class PeriodTest {

    @Test
    void readsWhatItWrites() {
        assertThat(Period.parse("2026-12-24")).hasToString("2026-12-24").extracting(Period::grain).isEqualTo(Grain.DAY);
        assertThat(Period.parse("2026-12-24T05")).hasToString("2026-12-24T05").extracting(Period::grain).isEqualTo(Grain.HOUR);
        assertThat(PartitionId.parse("ads.clicks/2026-12-24T05")).hasToString("ads.clicks/2026-12-24T05");
    }

    @Test
    void refusesAnythingElse() {
        for (String text : new String[] {"", "today", "2026-02-30", "2026-12-24T25", "2026-12-24T05:00"}) {
            assertThatThrownBy(() -> Period.parse(text)).as(text).isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> PartitionId.parse("2026-12-24")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void knowsWhichPeriodsOverlap() {
        assertThat(Period.parse("2026-12-24").overlapping(Grain.HOUR, 1, 2)).hasSize(27).startsWith(Period.parse("2026-12-23T23"))
                .endsWith(Period.parse("2026-12-25T01"));
        assertThat(Period.parse("2026-12-24T05").overlapping(Grain.DAY, 1, 0))
                .containsExactly(Period.parse("2026-12-23"), Period.parse("2026-12-24"));
        assertThat(Period.parse("2026-12-24T05").overlapping(Grain.HOUR, 0, 0)).containsExactly(Period.parse("2026-12-24T05"));
    }

    @Test
    void knowsTheNewestPeriodThatIsOver() {
        assertThat(Period.lastComplete(Grain.HOUR, Instant.parse("2026-12-24T05:59:59Z"))).hasToString("2026-12-24T04");
        assertThat(Period.lastComplete(Grain.HOUR, Instant.parse("2026-12-24T06:00:00Z"))).hasToString("2026-12-24T05");
        assertThat(Period.lastComplete(Grain.DAY, Instant.parse("2026-12-24T06:00:00Z"))).hasToString("2026-12-23");
    }
}
