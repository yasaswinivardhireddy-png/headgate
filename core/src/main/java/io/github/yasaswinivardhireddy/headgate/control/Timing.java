package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.State;
import java.time.Duration;

/**
 * How long to wait before looking again when no event arrives.
 *
 * @param start    for a job to be handed to EMR
 * @param run      between two looks at a running job
 * @param check    between two looks at a running query
 * @param announce for dependents to be told
 * @param retry    before the first retry of a failed job or check. Doubles with every attempt
 * @param patience how long a large job lets smaller ones overtake it
 * @param term     how long a leader stays in charge without extending its term
 */
public record Timing(Duration start, Duration run, Duration check, Duration announce, Duration retry, Duration patience,
                     Duration term) {

    public static final Timing DEFAULT = new Timing(Duration.ofSeconds(30), Duration.ofSeconds(60), Duration.ofSeconds(15),
            Duration.ofSeconds(10), Duration.ofSeconds(60), Duration.ofMinutes(10), Duration.ofSeconds(10));

    Duration of(State state) {
        return switch (state) {
            case STARTING -> start;
            case RUNNING -> run;
            case CHECKING -> check;
            default -> announce;
        };
    }
}
