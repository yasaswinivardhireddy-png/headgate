package io.github.yasaswinivardhireddy.headgate.service;

import io.github.yasaswinivardhireddy.headgate.control.Controller;
import io.github.yasaswinivardhireddy.headgate.control.Dispatcher;
import io.github.yasaswinivardhireddy.headgate.control.Intake;
import io.github.yasaswinivardhireddy.headgate.monitor.Inspector;
import io.github.yasaswinivardhireddy.headgate.port.Lake;
import io.github.yasaswinivardhireddy.headgate.port.Store;
import io.github.yasaswinivardhireddy.headgate.service.aws.AthenaCounts;
import io.github.yasaswinivardhireddy.headgate.service.aws.DynamoCatalog;
import io.github.yasaswinivardhireddy.headgate.service.aws.DynamoStore;
import io.github.yasaswinivardhireddy.headgate.service.aws.EmrServerlessJobs;
import io.github.yasaswinivardhireddy.headgate.service.aws.IcebergLake;
import io.github.yasaswinivardhireddy.headgate.service.aws.SqsHints;
import io.github.yasaswinivardhireddy.headgate.service.work.HintListener;
import io.github.yasaswinivardhireddy.headgate.service.work.Leader;
import io.github.yasaswinivardhireddy.headgate.service.work.Metrics;
import java.time.Clock;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.iceberg.aws.glue.GlueCatalog;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;
import software.amazon.awssdk.services.athena.AthenaClient;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.emrserverless.EmrServerlessClient;
import software.amazon.awssdk.services.sqs.SqsClient;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(Settings.class)
public class HeadgateApplication {

    public static void main(String[] args) {
        SpringApplication.run(HeadgateApplication.class, args);
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    DynamoDbClient dynamo() {
        return DynamoDbClient.create();
    }

    @Bean
    SqsClient sqs() {
        return SqsClient.create();
    }

    @Bean
    DynamoCatalog catalog(DynamoDbClient dynamo, Settings settings) {
        return new DynamoCatalog(dynamo, settings.table());
    }

    @Bean
    DynamoStore store(DynamoDbClient dynamo, Settings settings, Clock clock) {
        return new DynamoStore(dynamo, settings.table(), clock);
    }

    @Bean
    SqsHints hints(SqsClient sqs, Settings settings) {
        return new SqsHints(sqs, settings.queueUrl());
    }

    /** Hides the Glue catalog in there, because Spring cannot inspect it without Hadoop on the class path. */
    @Bean
    IcebergLake lake(Settings settings) {
        Map<String, String> properties = new HashMap<>(settings.catalog());
        properties.put("warehouse", settings.warehouse());
        properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        GlueCatalog glue = new GlueCatalog();
        glue.initialize("lake", properties);
        return new IcebergLake(glue);
    }

    @Bean
    Inspector inspector(DynamoCatalog catalog, Store store, Clock clock) {
        return new Inspector(catalog, store, clock);
    }

    @Bean
    Intake intake(Store store, SqsHints hints, Lake lake, Settings settings, Clock clock) {
        return new Intake(store, hints, lake, settings.timing(), clock);
    }

    /** What only instances need that move partitions along. The API gets by without EMR and Athena. */
    @Configuration
    @Profile("controller")
    static class ControllerRole {

        private final String instance = UUID.randomUUID().toString();

        @Bean
        EmrServerlessClient emr() {
            return EmrServerlessClient.create();
        }

        @Bean
        AthenaClient athena() {
            return AthenaClient.create();
        }

        @Bean
        Controller controller(DynamoCatalog catalog, Store store, SqsHints hints, EmrServerlessClient emr, AthenaClient athena,
                              Lake lake, Settings settings, Clock clock, Metrics metrics, ObjectProvider<Leader> leader) {
            Map<String, String> spark = new HashMap<>(settings.spark());
            spark.put("spark.jars", "/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar");
            spark.put("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions");
            spark.put("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog");
            spark.put("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog");
            spark.put("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
            spark.put("spark.sql.catalog.lake.warehouse", settings.warehouse());
            settings.catalog().forEach((name, value) -> spark.put("spark.sql.catalog.lake." + name, value));
            return new Controller(catalog, store, hints,
                    new EmrServerlessJobs(emr, settings.application(), settings.jobRole(), spark),
                    new AthenaCounts(athena, settings.workgroup()), lake, settings.timing(), clock, (before, after) -> {
                metrics.changed(before, after);
                leader.getObject().changed(before, after);
            });
        }

        @Bean
        Metrics metrics(Clock clock) {
            return new Metrics(clock);
        }

        @Bean
        HintListener listener(SqsClient sqs, Settings settings, Store store, Controller controller) {
            return new HintListener(sqs, settings.queueUrl(), store, controller::look);
        }

        @Bean
        Leader leader(DynamoCatalog catalog, Store store, SqsHints hints, Controller controller, Inspector inspector,
                      Metrics metrics, Settings settings, Clock clock) {
            Dispatcher dispatcher = new Dispatcher(instance, catalog, store, hints, settings.maxVcpu(), settings.timing(), clock);
            return new Leader(dispatcher, controller, catalog, store, inspector, metrics);
        }
    }
}
