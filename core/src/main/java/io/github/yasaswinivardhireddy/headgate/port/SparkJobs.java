package io.github.yasaswinivardhireddy.headgate.port;

import java.util.List;

/** Runs Spark jobs. In production: EMR Serverless. */
public interface SparkJobs {

    /** Starting a job again with the same token returns the first run instead of starting another. */
    String start(SparkJob job);

    Progress<Void> look(String jobRun);

    record SparkJob(String token, String name, String jar, String mainClass, List<String> arguments, int vcpu,
                    int timeoutMinutes) {
    }

    /** The job can never start like this, so trying again is pointless. */
    class Refused extends RuntimeException {
        public Refused(String message) {
            super(message);
        }
    }
}
