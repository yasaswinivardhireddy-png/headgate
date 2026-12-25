package io.github.yasaswinivardhireddy.headgate.model;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;

/**
 * What a team promises about some data: how it is split into periods, when each period is ready, which checks it passes,
 * and how it is built.
 *
 * @param id                 table in the lake, such as {@code ads.campaign_daily}
 * @param owner              team that may change it, and whose share of the capacity it uses
 * @param timeColumn         partition column: a DATE for daily data, a TIMESTAMP for hourly data
 * @param readyWithinMinutes how long after the end of a period it must be available
 * @param startFrom          first day of data
 * @param build              null when the data comes from outside and its producer announces every period
 */
public record Dataset(String id, String owner, Grain grain, String timeColumn, int readyWithinMinutes, LocalDate startFrom,
                      List<Check> checks, Build build) {

    /**
     * @param before input periods needed before the ones that overlap the output
     * @param after  input periods needed after them, for example two more hours of clicks for a day of impressions
     */
    public record Input(String dataset, int before, int after) {
    }

    /** A Spark job that writes one period. */
    public record Build(List<Input> inputs, String jar, String mainClass, int vcpu, int maxAttempts, int timeoutMinutes) {

        public Build {
            inputs = List.copyOf(inputs);
        }
    }

    public Dataset {
        checks = checks == null ? List.of() : List.copyOf(checks);
    }

    public boolean isBuiltHere() {
        return build != null;
    }

    public Instant due(Period period) {
        return period.completeAt().plus(Duration.ofMinutes(readyWithinMinutes));
    }

    public Period firstPeriod() {
        return new Period(grain, startFrom.atStartOfDay());
    }
}
