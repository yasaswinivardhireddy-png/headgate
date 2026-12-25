package io.github.yasaswinivardhireddy.headgate.service;

import io.github.yasaswinivardhireddy.headgate.testkit.aws.AwsApi.Faults;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.LocalAws;
import io.github.yasaswinivardhireddy.headgate.testkit.aws.PretendEngine;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/** Starts the stand-in for AWS once for all tests. */
final class SharedAws {

    /** What the AWS SDK reads instead of environment variables. */
    private static final Map<String, String> SETTINGS = Map.of(
            "aws.region", "AWS_REGION",
            "aws.accessKeyId", "AWS_ACCESS_KEY_ID",
            "aws.secretAccessKey", "AWS_SECRET_ACCESS_KEY",
            "aws.endpointUrlDynamoDb", "AWS_ENDPOINT_URL_DYNAMODB",
            "aws.endpointUrlSqs", "AWS_ENDPOINT_URL_SQS",
            "aws.endpointUrlEmrServerless", "AWS_ENDPOINT_URL_EMR_SERVERLESS",
            "aws.endpointUrlAthena", "AWS_ENDPOINT_URL_ATHENA");

    private static LocalAws aws;

    private SharedAws() {
    }

    static synchronized LocalAws get() {
        if (aws == null) {
            try {
                aws = new LocalAws(Path.of("../testkit/target/native").toAbsolutePath().normalize(), "localhost",
                        catalog -> new PretendEngine(catalog, Duration.ofMillis(100)), Faults.NONE);
                Map<String, String> environment = aws.environment();
                SETTINGS.forEach((property, variable) -> System.setProperty(property, environment.get(variable)));
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }
        return aws;
    }
}
