package io.github.yasaswinivardhireddy.headgate.testkit;

import io.github.yasaswinivardhireddy.headgate.model.Check;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Build;
import io.github.yasaswinivardhireddy.headgate.model.Dataset.Input;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import java.time.LocalDate;
import java.util.List;

/** A small advertising lake for tests: events by the hour, and what billing and measurement make of them. */
public final class Ads {

    public static final String JAR = "s3://code/headgate-jobs.jar";

    private Ads() {
    }

    /** @param first day for which there are events. What is built from them starts a day later */
    public static List<Dataset> datasets(LocalDate first) {
        return List.of(
                source("ads.impressions", Grain.HOUR, first),
                source("ads.clicks", Grain.HOUR, first),
                source("ads.campaigns", Grain.DAY, first),
                built("ads.valid_clicks", "traffic", Grain.HOUR, 16, first.plusDays(1),
                        new Input("ads.clicks", 0, 0), new Input("ads.impressions", 1, 0)),
                built("ads.campaign_daily", "measurement", Grain.DAY, 32, first.plusDays(1), new Input("ads.impressions", 0, 0),
                        new Input("ads.valid_clicks", 0, 2), new Input("ads.campaigns", 0, 0)),
                built("ads.billing_daily", "billing", Grain.DAY, 8, first.plusDays(1), new Input("ads.campaign_daily", 0, 0)),
                built("ads.reach", "measurement", Grain.DAY, 24, first.plusDays(2), new Input("ads.campaign_daily", 1, 0)));
    }

    public static Dataset source(String id, Grain grain, LocalDate first, Check... checks) {
        return new Dataset(id, "ingest", grain, "at", 30, first, checks.length > 0 ? List.of(checks) : unique(), null);
    }

    public static Dataset built(String id, String owner, Grain grain, int vcpu, LocalDate first, Input... inputs) {
        return new Dataset(id, owner, grain, "at", 120, first, unique(), new Build(List.of(inputs), JAR, "Job", vcpu, 3, 60));
    }

    private static List<Check> unique() {
        return List.of(new Check(Check.Kind.UNIQUE, "id"));
    }
}
