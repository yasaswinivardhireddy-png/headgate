package io.github.yasaswinivardhireddy.headgate.model;

/** A rule that a period must pass before anyone may use it. {@code of} means something else for every kind. */
public record Check(Kind kind, String of) {

    public enum Kind {
        /** The column {@code of} is never null. */
        NOT_NULL,
        /** The columns {@code of}, separated by commas, identify a row. */
        UNIQUE,
        /** The SQL condition {@code of} holds for every row. */
        ALWAYS,
        /** The number of rows is within {@code of} percent of what is usual for this dataset. */
        STEADY_ROWS
    }

    @Override
    public String toString() {
        return switch (kind) {
            case NOT_NULL -> of + " is never null";
            case UNIQUE -> of + " is unique";
            case ALWAYS -> of;
            case STEADY_ROWS -> "rows within " + of + "% of usual";
        };
    }
}
