package io.github.yasaswinivardhireddy.headgate.control;

import io.github.yasaswinivardhireddy.headgate.model.Check;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Grain;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.OptionalDouble;

/** Turns the checks of a dataset into one query, because Athena bills every scan, and judges its result. */
public final class Checks {

    private static final DateTimeFormatter SECONDS = DateTimeFormatter.ofPattern("uuuu-MM-dd HH:mm:ss");

    private Checks() {
    }

    public static String sql(Dataset dataset, Period period, String snapshot) {
        List<String> counts = new ArrayList<>(List.of("COUNT(*)"));
        for (Check check : dataset.checks()) {
            switch (check.kind()) {
                case NOT_NULL -> counts.add("COUNT_IF(%s IS NULL)".formatted(check.of()));
                case UNIQUE -> counts.add("COUNT(*) - COUNT(DISTINCT %s)".formatted(
                        check.of().contains(",") ? "ROW(" + check.of() + ")" : check.of()));
                case ALWAYS -> counts.add("COUNT_IF(NOT COALESCE(%s, FALSE))".formatted(check.of()));
                case STEADY_ROWS -> { }
            }
        }
        String[] name = dataset.id().split("\\.");
        return "SELECT %s FROM \"%s\".\"%s\"%s WHERE %s".formatted(String.join(", ", counts), name[0], name[1],
                snapshot == null ? "" : " FOR VERSION AS OF " + Long.parseLong(snapshot),
                filter(dataset.timeColumn(), period));
    }

    static String filter(String column, Period period) {
        return period.grain() == Grain.DAY
                ? "%s = DATE '%s'".formatted(column, period)
                : "%1$s >= %2$s AND %1$s < %3$s".formatted(column, timestamp(period.start()), timestamp(period.end()));
    }

    /** What is wrong with the data, in words. Empty when it may be published. */
    public static List<String> problems(Dataset dataset, List<Long> counts, OptionalDouble usualRows) {
        long rows = counts.get(0);
        List<String> problems = new ArrayList<>();
        int next = 1;
        for (Check check : dataset.checks()) {
            if (check.kind() == Check.Kind.STEADY_ROWS) {
                double usual = usualRows.orElse(rows);
                if (rows == 0 || Math.abs(rows - usual) * 100 > usual * Integer.parseInt(check.of())) {
                    problems.add(String.format(Locale.ROOT, "%s: %,d rows, usually %,.0f", check, rows, usual));
                }
            } else if (counts.get(next++) > 0) {
                problems.add(String.format(Locale.ROOT, "%s: not for %,d of %,d rows", check, counts.get(next - 1), rows));
            }
        }
        return problems;
    }

    private static String timestamp(LocalDateTime time) {
        return "TIMESTAMP '" + time.format(SECONDS) + "'";
    }
}
