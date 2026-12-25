package io.github.yasaswinivardhireddy.headgate.control;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.yasaswinivardhireddy.headgate.model.Check;
import io.github.yasaswinivardhireddy.headgate.model.Check.Kind;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.time.LocalDate;
import java.util.List;
import java.util.OptionalDouble;
import org.junit.jupiter.api.Test;

class ChecksTest {

    private static Dataset dataset(Grain grain, String column, Check... checks) {
        return new Dataset("ads.billing", "billing", grain, column, 60, LocalDate.of(2026, 1, 1), List.of(checks), null);
    }

    @Test
    void asksEverythingInOneQuery() {
        Dataset daily = dataset(Grain.DAY, "day", new Check(Kind.NOT_NULL, "campaign_id"), new Check(Kind.UNIQUE, "day, campaign_id"),
                new Check(Kind.STEADY_ROWS, "30"), new Check(Kind.ALWAYS, "clicks <= impressions"), new Check(Kind.UNIQUE, "id"));

        assertThat(Checks.sql(daily, Period.parse("2026-12-24"), "42")).isEqualTo("SELECT COUNT(*), COUNT_IF(campaign_id IS NULL), "
                + "COUNT(*) - COUNT(DISTINCT ROW(day, campaign_id)), COUNT_IF(NOT COALESCE(clicks <= impressions, FALSE)), "
                + "COUNT(*) - COUNT(DISTINCT id) FROM \"ads\".\"billing\" FOR VERSION AS OF 42 WHERE day = DATE '2026-12-24'");
        assertThat(Checks.sql(dataset(Grain.HOUR, "event_time"), Period.parse("2026-12-24T23"), null)).isEqualTo(
                "SELECT COUNT(*) FROM \"ads\".\"billing\" WHERE event_time >= TIMESTAMP '2026-12-24 23:00:00' "
                        + "AND event_time < TIMESTAMP '2026-12-25 00:00:00'");
    }

    @Test
    void saysWhatIsWrong() {
        Dataset daily = dataset(Grain.DAY, "day", new Check(Kind.NOT_NULL, "campaign_id"), new Check(Kind.STEADY_ROWS, "30"),
                new Check(Kind.ALWAYS, "clicks <= impressions"));

        assertThat(Checks.problems(daily, List.of(1300L, 0L, 0L), OptionalDouble.of(1000))).isEmpty();
        assertThat(Checks.problems(daily, List.of(1301L, 2L, 7L), OptionalDouble.of(1000))).containsExactly(
                "campaign_id is never null: not for 2 of 1,301 rows", "rows within 30% of usual: 1,301 rows, usually 1,000",
                "clicks <= impressions: not for 7 of 1,301 rows");
        assertThat(Checks.problems(daily, List.of(50L, 0L, 0L), OptionalDouble.empty())).isEmpty();
        assertThat(Checks.problems(daily, List.of(0L, 0L, 0L), OptionalDouble.empty())).hasSize(1);
    }
}
