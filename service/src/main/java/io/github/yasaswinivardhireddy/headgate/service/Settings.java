package io.github.yasaswinivardhireddy.headgate.service;

import io.github.yasaswinivardhireddy.headgate.control.Timing;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param table       DynamoDB table with all state
 * @param queueUrl    SQS queue for hints and for the events of EMR and Athena
 * @param application EMR Serverless application that runs the jobs
 * @param jobRole     IAM role of the jobs
 * @param workgroup   Athena workgroup, which also decides where results go
 * @param warehouse   where new tables are created, such as {@code s3://bucket/warehouse}
 * @param maxVcpu     capacity that all jobs together may use
 * @param pollMillis  how often the leader looks for something to start
 * @param catalog     more settings for the Iceberg catalog, such as another endpoint
 * @param spark       more settings for every Spark job
 */
@ConfigurationProperties("headgate")
public record Settings(String table, String queueUrl, String application, String jobRole, String workgroup, String warehouse,
                       int maxVcpu, long pollMillis, Timing timing, @DefaultValue Map<String, String> catalog,
                       @DefaultValue Map<String, String> spark) {
}
