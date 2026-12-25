package io.github.yasaswinivardhireddy.headgate.service.aws;

import io.github.yasaswinivardhireddy.headgate.port.Progress;
import io.github.yasaswinivardhireddy.headgate.port.SparkJobs;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;
import software.amazon.awssdk.services.emrserverless.EmrServerlessClient;
import software.amazon.awssdk.services.emrserverless.model.JobRun;
import software.amazon.awssdk.services.emrserverless.model.ValidationException;

/** Runs jobs on EMR Serverless, which starts workers for a job and stops them afterwards. */
public final class EmrServerlessJobs implements SparkJobs {

    private static final int WORKER_VCPU = 4;

    private final EmrServerlessClient emr;
    private final String application;
    private final String jobRole;
    private final Map<String, String> settings;

    /** @param settings Spark configuration that is the same for every job, such as the Iceberg catalog */
    public EmrServerlessJobs(EmrServerlessClient emr, String application, String jobRole, Map<String, String> settings) {
        this.emr = emr;
        this.application = application;
        this.jobRole = jobRole;
        this.settings = Map.copyOf(settings);
    }

    @Override
    public String start(SparkJob job) {
        try {
            return emr.startJobRun(r -> r.applicationId(application).executionRoleArn(jobRole).clientToken(job.token())
                    .name(job.name()).executionTimeoutMinutes((long) job.timeoutMinutes())
                    .jobDriver(driver -> driver.sparkSubmit(submit -> submit.entryPoint(job.jar())
                            .entryPointArguments(job.arguments()).sparkSubmitParameters(parameters(job))))).jobRunId();
        } catch (ValidationException e) {
            throw new Refused(e.getMessage());
        }
    }

    @Override
    public Progress<Void> look(String jobRun) {
        JobRun run = emr.getJobRun(r -> r.applicationId(application).jobRunId(jobRun)).jobRun();
        return switch (run.state()) {
            case SUCCESS -> Progress.succeeded(null);
            case FAILED, CANCELLED -> Progress.failed(run.stateDetails());
            default -> Progress.active();
        };
    }

    /** One worker for the driver, and executors for the rest of what the job may use. */
    private String parameters(SparkJob job) {
        Map<String, String> all = new LinkedHashMap<>(settings);
        all.put("spark.driver.cores", Integer.toString(WORKER_VCPU));
        all.put("spark.driver.memory", "14g");
        all.put("spark.executor.cores", Integer.toString(WORKER_VCPU));
        all.put("spark.executor.memory", "14g");
        all.put("spark.dynamicAllocation.maxExecutors", Integer.toString((job.vcpu() - WORKER_VCPU) / WORKER_VCPU));
        return "--class " + job.mainClass() + all.entrySet().stream()
                .map(entry -> " --conf " + entry.getKey() + "=" + entry.getValue()).collect(Collectors.joining());
    }
}
