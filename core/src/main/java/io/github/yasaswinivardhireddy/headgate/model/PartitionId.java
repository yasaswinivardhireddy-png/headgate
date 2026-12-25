package io.github.yasaswinivardhireddy.headgate.model;

/** One period of one dataset, such as {@code ads.impressions/2026-12-24T05}. */
public record PartitionId(String dataset, Period period) {

    public static PartitionId parse(String text) {
        int slash = text.indexOf('/');
        if (slash < 1) {
            throw new IllegalArgumentException("Not a partition: " + text);
        }
        return new PartitionId(text.substring(0, slash), Period.parse(text.substring(slash + 1)));
    }

    @Override
    public String toString() {
        return dataset + "/" + period;
    }
}
