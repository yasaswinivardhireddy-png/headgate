package io.github.yasaswinivardhireddy.headgate.testkit.aws;

import java.util.List;

/** Does the work behind EMR and Athena. */
public interface Engine {

    /** Runs a job until it ends. Throws when it fails. */
    void run(Job job) throws Exception;

    /** Returns the only row of the result. */
    List<String> query(String sql) throws Exception;

    /** @param settings the parameters for spark-submit, such as {@code --class} and {@code --conf} */
    record Job(String jar, List<String> arguments, String settings) {
    }
}
