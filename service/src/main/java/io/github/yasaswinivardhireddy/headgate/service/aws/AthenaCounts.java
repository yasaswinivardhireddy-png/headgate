package io.github.yasaswinivardhireddy.headgate.service.aws;

import io.github.yasaswinivardhireddy.headgate.control.Checks;
import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import io.github.yasaswinivardhireddy.headgate.port.Counts;
import io.github.yasaswinivardhireddy.headgate.port.Progress;
import java.util.List;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.athena.model.QueryExecutionStatus;
import software.amazon.awssdk.services.athena.model.Row;

/** Counts with Athena, which reads the snapshot that waits for its checks. */
public final class AthenaCounts implements Counts {

    private final AthenaClient athena;
    private final String workgroup;

    public AthenaCounts(AthenaClient athena, String workgroup) {
        this.athena = athena;
        this.workgroup = workgroup;
    }

    @Override
    public String start(String token, Dataset dataset, Period period, String snapshot) {
        return athena.startQueryExecution(r -> r.clientRequestToken(token).workGroup(workgroup)
                .queryString(Checks.sql(dataset, period, snapshot))).queryExecutionId();
    }

    @Override
    public Progress<List<Long>> look(String query) {
        QueryExecutionStatus status = athena.getQueryExecution(r -> r.queryExecutionId(query)).queryExecution().status();
        return switch (status.state()) {
            case SUCCEEDED -> Progress.succeeded(result(query));
            case FAILED, CANCELLED -> Progress.failed(status.stateChangeReason());
            default -> Progress.active();
        };
    }

    private List<Long> result(String query) {
        List<Row> rows = athena.getQueryResults(r -> r.queryExecutionId(query)).resultSet().rows();
        return rows.get(1).data().stream().map(field -> Long.valueOf(field.varCharValue())).toList(); // After the header.
    }
}
