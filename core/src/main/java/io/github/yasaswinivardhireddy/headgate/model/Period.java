package io.github.yasaswinivardhireddy.headgate.model;

import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.stream.Stream;

/** One hour or one day of data, in UTC. Written as {@code 2026-12-24T05} or {@code 2026-12-24}. */
public record Period(Grain grain, LocalDateTime start) implements Comparable<Period> {

    private static final DateTimeFormatter HOUR = DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH");

    public Period {
        if (!start.equals(start.truncatedTo(grain.unit()))) {
            throw new IllegalArgumentException(start + " is not the start of a period");
        }
    }

    public static Period parse(String text) {
        try {
            return text.length() == 10
                    ? new Period(Grain.DAY, LocalDate.parse(text).atStartOfDay())
                    : new Period(Grain.HOUR, LocalDateTime.parse(text, HOUR));
        } catch (DateTimeException e) {
            throw new IllegalArgumentException("Not a period: " + text + ". Write 2026-12-24 or 2026-12-24T05.");
        }
    }

    public static Period containing(Grain grain, LocalDateTime time) {
        return new Period(grain, time.truncatedTo(grain.unit()));
    }

    /** The newest period that is over. */
    public static Period lastComplete(Grain grain, Instant now) {
        return containing(grain, LocalDateTime.ofInstant(now, ZoneOffset.UTC)).plus(-1);
    }

    public LocalDateTime end() {
        return start.plus(1, grain.unit());
    }

    /** When all data of the period can exist. */
    public Instant completeAt() {
        return end().toInstant(ZoneOffset.UTC);
    }

    public Period plus(long periods) {
        return new Period(grain, start.plus(periods, grain.unit()));
    }

    /** Every period from this one up to and including {@code last}. */
    public Stream<Period> to(Period last) {
        return Stream.iterate(this, period -> period.compareTo(last) <= 0, period -> period.plus(1));
    }

    /** The periods of a grain that overlap this one, extended by some periods on both sides. */
    public List<Period> overlapping(Grain other, int before, int after) {
        return containing(other, start).plus(-before).to(containing(other, end().minusNanos(1)).plus(after)).toList();
    }

    @Override
    public int compareTo(Period other) {
        return start.compareTo(other.start);
    }

    @Override
    public String toString() {
        return grain == Grain.DAY ? start.toLocalDate().toString() : start.format(HOUR);
    }
}
