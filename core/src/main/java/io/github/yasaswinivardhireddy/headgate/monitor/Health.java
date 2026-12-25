package io.github.yasaswinivardhireddy.headgate.monitor;

import java.time.Instant;
import java.util.List;

/**
 * How well a dataset serves the people who use it, in three numbers between 0 and 1.
 *
 * @param periods      periods that were due in the last days
 * @param availability share of them that were there on time
 * @param quality      share of those that arrived whose newest data passed its checks
 * @param usability    share of those that readers can use whose files are large enough to be read quickly
 * @param late         what is missing right now, and why
 */
public record Health(String dataset, String owner, int periods, double availability, double quality, double usability,
                     List<Late> late) {

    /** @param cause the first thing in the way, which is often far upstream */
    public record Late(String period, Instant dueAt, String cause) {
    }
}
