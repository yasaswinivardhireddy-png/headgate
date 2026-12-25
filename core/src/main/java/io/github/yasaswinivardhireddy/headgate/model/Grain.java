package io.github.yasaswinivardhireddy.headgate.model;

import java.time.temporal.ChronoUnit;

/** How much time one partition of a dataset covers. */
public enum Grain {
    HOUR(ChronoUnit.HOURS),
    DAY(ChronoUnit.DAYS);

    private final ChronoUnit unit;

    Grain(ChronoUnit unit) {
        this.unit = unit;
    }

    public ChronoUnit unit() {
        return unit;
    }
}
