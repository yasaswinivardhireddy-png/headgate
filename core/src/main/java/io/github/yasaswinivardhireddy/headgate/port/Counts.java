package io.github.yasaswinivardhireddy.headgate.port;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.util.List;

/** Counts what the checks of a dataset need to know. In production: one Athena query. */
public interface Counts {

    /** Asking again with the same token returns the first query instead of starting another. */
    String start(String token, Dataset dataset, Period period, String snapshot);

    /** The result has the number of rows first, then one number for every check that counts rows. */
    Progress<List<Long>> look(String query);
}
