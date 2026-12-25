package io.github.yasaswinivardhireddy.headgate.port;

import io.github.yasaswinivardhireddy.headgate.model.Dataset;
import io.github.yasaswinivardhireddy.headgate.model.Period;
import java.util.Optional;

/** The tables. In production: Iceberg tables in S3, registered in the Glue catalog. */
public interface Lake {

    /** The newest snapshot that readers of this table see. Empty when nothing was ever written. */
    Optional<String> current(String dataset);

    /** The snapshot that the build with this token wrote, whether readers can see it yet or not. */
    Optional<String> staged(String dataset, String token);

    /**
     * Lets readers see what the build with this token wrote. Publishing again returns what was published the first time.
     *
     * @throws Outdated when someone else changed the same data since the job read it
     */
    Published publish(Dataset dataset, Period period, String token);

    /** Describes a period in a snapshot that someone else published. */
    Published describe(Dataset dataset, Period period, String snapshot);

    record Published(String snapshot, long rows, long bytes, int files) {
    }

    class Outdated extends RuntimeException {
        public Outdated(String message) {
            super(message);
        }
    }
}
