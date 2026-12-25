package io.github.yasaswinivardhireddy.headgate.infra;

import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import software.amazon.awscdk.Acknowledgment;
import software.amazon.awscdk.ArnComponents;
import software.amazon.awscdk.CfnOutput;
import software.amazon.awscdk.Duration;
import software.amazon.awscdk.RemovalPolicy;
import software.amazon.awscdk.Stack;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.Validations;
import software.amazon.awscdk.aws_apigatewayv2_authorizers.HttpIamAuthorizer;
import software.amazon.awscdk.aws_apigatewayv2_integrations.HttpServiceDiscoveryIntegration;
import software.amazon.awscdk.services.apigatewayv2.AddRoutesOptions;
import software.amazon.awscdk.services.apigatewayv2.HttpApi;
import software.amazon.awscdk.services.apigatewayv2.HttpMethod;
import software.amazon.awscdk.services.apigatewayv2.HttpStage;
import software.amazon.awscdk.services.apigatewayv2.IAccessLogDestination;
import software.amazon.awscdk.services.apigatewayv2.IAccessLogSettings;
import software.amazon.awscdk.services.apigatewayv2.LogGroupLogDestination;
import software.amazon.awscdk.services.apigatewayv2.MappingValue;
import software.amazon.awscdk.services.apigatewayv2.ParameterMapping;
import software.amazon.awscdk.services.apigatewayv2.VpcLink;
import software.amazon.awscdk.services.athena.CfnWorkGroup;
import software.amazon.awscdk.services.cloudwatch.Alarm;
import software.amazon.awscdk.services.cloudwatch.ComparisonOperator;
import software.amazon.awscdk.services.cloudwatch.Dashboard;
import software.amazon.awscdk.services.cloudwatch.GraphWidget;
import software.amazon.awscdk.services.cloudwatch.IMetric;
import software.amazon.awscdk.services.cloudwatch.Metric;
import software.amazon.awscdk.services.cloudwatch.SearchExpression;
import software.amazon.awscdk.services.cloudwatch.TreatMissingData;
import software.amazon.awscdk.services.cloudwatch.actions.SnsAction;
import software.amazon.awscdk.services.dynamodb.Attribute;
import software.amazon.awscdk.services.dynamodb.AttributeType;
import software.amazon.awscdk.services.dynamodb.BillingMode;
import software.amazon.awscdk.services.dynamodb.GlobalSecondaryIndexProps;
import software.amazon.awscdk.services.dynamodb.PointInTimeRecoverySpecification;
import software.amazon.awscdk.services.dynamodb.Table;
import software.amazon.awscdk.services.ec2.FlowLogOptions;
import software.amazon.awscdk.services.ec2.GatewayVpcEndpointAwsService;
import software.amazon.awscdk.services.ec2.GatewayVpcEndpointOptions;
import software.amazon.awscdk.services.ec2.Port;
import software.amazon.awscdk.services.ec2.SecurityGroup;
import software.amazon.awscdk.services.ec2.Vpc;
import software.amazon.awscdk.services.ecr.IRepository;
import software.amazon.awscdk.services.ecr.Repository;
import software.amazon.awscdk.services.ecs.AwsLogDriverProps;
import software.amazon.awscdk.services.ecs.CloudMapNamespaceOptions;
import software.amazon.awscdk.services.ecs.CloudMapOptions;
import software.amazon.awscdk.services.ecs.Cluster;
import software.amazon.awscdk.services.ecs.ContainerDefinition;
import software.amazon.awscdk.services.ecs.ContainerDefinitionOptions;
import software.amazon.awscdk.services.ecs.ContainerImage;
import software.amazon.awscdk.services.ecs.ContainerInsights;
import software.amazon.awscdk.services.ecs.CpuArchitecture;
import software.amazon.awscdk.services.ecs.DeploymentCircuitBreaker;
import software.amazon.awscdk.services.ecs.FargateService;
import software.amazon.awscdk.services.ecs.FargateTaskDefinition;
import software.amazon.awscdk.services.ecs.LogDriver;
import software.amazon.awscdk.services.ecs.OperatingSystemFamily;
import software.amazon.awscdk.services.ecs.PortMapping;
import software.amazon.awscdk.services.ecs.RuntimePlatform;
import software.amazon.awscdk.services.emrserverless.CfnApplication;
import software.amazon.awscdk.services.events.EventPattern;
import software.amazon.awscdk.services.events.Rule;
import software.amazon.awscdk.services.events.targets.SqsQueue;
import software.amazon.awscdk.services.glue.CfnDatabase;
import software.amazon.awscdk.services.iam.IRole;
import software.amazon.awscdk.services.iam.PolicyStatement;
import software.amazon.awscdk.services.iam.Role;
import software.amazon.awscdk.services.iam.ServicePrincipal;
import software.amazon.awscdk.services.logs.LogGroup;
import software.amazon.awscdk.services.logs.RetentionDays;
import software.amazon.awscdk.services.s3.BlockPublicAccess;
import software.amazon.awscdk.services.s3.Bucket;
import software.amazon.awscdk.services.s3.BucketEncryption;
import software.amazon.awscdk.services.s3.LifecycleRule;
import software.amazon.awscdk.services.servicediscovery.DnsRecordType;
import software.amazon.awscdk.services.sns.Topic;
import software.amazon.awscdk.services.sqs.DeadLetterQueue;
import software.amazon.awscdk.services.sqs.Queue;
import software.constructs.Construct;

/** Headgate with everything it needs. Nothing here has to be patched, and jobs only cost something while they run. */
public final class HeadgateStack extends Stack {

    private static final String NAMESPACE = "Headgate";
    private static final int PORT = 8080;

    /**
     * @param version  tag of the image in the ECR repository {@code headgate}
     * @param database Glue database with the tables
     * @param maxVcpu  capacity for all jobs together
     */
    public record Settings(String version, String database, int maxVcpu) {
    }

    private record AccessLogs(IAccessLogDestination getDestination) implements IAccessLogSettings {
    }

    private final Settings settings;
    private final Table table;
    private final Queue deadLetters;
    private final Queue hints;
    private final Bucket lake;
    private final Bucket results;
    private final CfnApplication spark;
    private final Role jobRole;
    private final CfnWorkGroup athena;

    public HeadgateStack(Construct scope, String id, StackProps props, Settings settings) {
        super(scope, id, props);
        this.settings = settings;

        table = Table.Builder.create(this, "State")
                .partitionKey(attribute("pk", AttributeType.STRING)).sortKey(attribute("sk", AttributeType.STRING))
                .billingMode(BillingMode.PAY_PER_REQUEST).timeToLiveAttribute("expires")
                .pointInTimeRecoverySpecification(PointInTimeRecoverySpecification.builder().pointInTimeRecoveryEnabled(true).build())
                .deletionProtection(true).removalPolicy(RemovalPolicy.RETAIN).build();
        table.addGlobalSecondaryIndex(GlobalSecondaryIndexProps.builder().indexName("open")
                .partitionKey(attribute("openKey", AttributeType.STRING)).sortKey(attribute("openAt", AttributeType.NUMBER)).build());

        deadLetters = Queue.Builder.create(this, "DeadLetters").enforceSsl(true).retentionPeriod(Duration.days(14)).build();
        hints = Queue.Builder.create(this, "Hints").enforceSsl(true).visibilityTimeout(Duration.minutes(2))
                .deadLetterQueue(DeadLetterQueue.builder().queue(deadLetters).maxReceiveCount(10).build()).build();

        lake = bucket("Lake", RemovalPolicy.RETAIN).build();
        results = bucket("QueryResults", RemovalPolicy.DESTROY)
                .lifecycleRules(List.of(LifecycleRule.builder().expiration(Duration.days(7)).build())).build();
        Bucket code = bucket("Code", RemovalPolicy.RETAIN).versioned(true).build();
        CfnDatabase.Builder.create(this, "Database").catalogId(getAccount())
                .databaseInput(CfnDatabase.DatabaseInputProperty.builder().name(settings.database()).build()).build();

        spark = CfnApplication.Builder.create(this, "Spark").name("headgate").type("SPARK").releaseLabel("emr-7.14.0")
                .architecture("ARM64")
                .maximumCapacity(CfnApplication.MaximumAllowedResourcesProperty.builder().cpu(settings.maxVcpu() + "vCPU")
                        .memory(settings.maxVcpu() * 4 + "GB").build())
                .autoStartConfiguration(CfnApplication.AutoStartConfigurationProperty.builder().enabled(true).build())
                .autoStopConfiguration(CfnApplication.AutoStopConfigurationProperty.builder().enabled(true).idleTimeoutMinutes(5).build())
                .build();
        jobRole = Role.Builder.create(this, "JobRole").assumedBy(new ServicePrincipal("emr-serverless.amazonaws.com")).build();
        lake.grantReadWrite(jobRole);
        code.grantRead(jobRole);
        jobRole.addToPolicy(tables("glue:GetDatabase", "glue:GetTable", "glue:CreateTable", "glue:UpdateTable"));

        athena = CfnWorkGroup.Builder.create(this, "Checks").name("headgate").workGroupConfiguration(
                CfnWorkGroup.WorkGroupConfigurationProperty.builder().enforceWorkGroupConfiguration(true)
                        .publishCloudWatchMetricsEnabled(true).bytesScannedCutoffPerQuery(2L << 40)
                        .resultConfiguration(CfnWorkGroup.ResultConfigurationProperty.builder()
                                .outputLocation("s3://" + results.getBucketName() + "/checks/")
                                .encryptionConfiguration(CfnWorkGroup.EncryptionConfigurationProperty.builder()
                                        .encryptionOption("SSE_S3").build()).build()).build()).build();
        listenToEvents();

        Vpc vpc = Vpc.Builder.create(this, "Network").maxAzs(2).natGateways(1)
                .gatewayEndpoints(Map.of("S3", endpoint(GatewayVpcEndpointAwsService.S3),
                        "Dynamo", endpoint(GatewayVpcEndpointAwsService.DYNAMODB)))
                .flowLogs(Map.of("All", FlowLogOptions.builder().build())).build();
        Cluster cluster = Cluster.Builder.create(this, "Cluster").vpc(vpc).containerInsightsV2(ContainerInsights.ENABLED)
                .defaultCloudMapNamespace(CloudMapNamespaceOptions.builder().name("headgate.internal").build()).build();
        IRepository images = Repository.fromRepositoryName(this, "Images", "headgate");
        FargateService api = service("Api", "api", cluster, images);
        FargateService controller = service("Controller", "controller", cluster, images);
        permit(api.getTaskDefinition().getTaskRole(), controller.getTaskDefinition().getTaskRole());
        HttpApi gateway = expose(api, vpc);
        watch();
        acknowledge();

        CfnOutput.Builder.create(this, "Url").value(gateway.getApiEndpoint()).build();
        CfnOutput.Builder.create(this, "CodeBucket").value(code.getBucketName()).build();
    }

    /** Only the end of jobs and checks matters, and only of those that Headgate started. */
    private void listenToEvents() {
        Rule.Builder.create(this, "JobsEnd").targets(List.of(new SqsQueue(hints))).eventPattern(EventPattern.builder()
                .source(List.of("aws.emr-serverless")).detailType(List.of("EMR Serverless Job Run State Change"))
                .detail(Map.of("applicationId", List.of(spark.getAttrApplicationId()), "state", List.of("SUCCESS", "FAILED", "CANCELLED")))
                .build()).build();
        Rule.Builder.create(this, "ChecksEnd").targets(List.of(new SqsQueue(hints))).eventPattern(EventPattern.builder()
                .source(List.of("aws.athena")).detailType(List.of("Athena Query State Change"))
                .detail(Map.of("workgroupName", List.of("headgate"), "currentState", List.of("SUCCEEDED", "FAILED", "CANCELLED")))
                .build()).build();
    }

    private FargateService service(String id, String role, Cluster cluster, IRepository images) {
        FargateTaskDefinition task = FargateTaskDefinition.Builder.create(this, id + "Task").cpu(512).memoryLimitMiB(1024)
                .runtimePlatform(RuntimePlatform.builder().cpuArchitecture(CpuArchitecture.ARM64)
                        .operatingSystemFamily(OperatingSystemFamily.LINUX).build()).build();
        ContainerDefinition container = task.addContainer("service", ContainerDefinitionOptions.builder()
                .image(ContainerImage.fromEcrRepository(images, settings.version()))
                .logging(LogDriver.awsLogs(AwsLogDriverProps.builder().streamPrefix(role)
                        .logGroup(LogGroup.Builder.create(this, id + "Logs").retention(RetentionDays.ONE_MONTH).build()).build()))
                .portMappings(List.of(PortMapping.builder().containerPort(PORT).build()))
                .environment(Map.ofEntries(Map.entry("SPRING_PROFILES_ACTIVE", role),
                        Map.entry("HEADGATE_TABLE", table.getTableName()), Map.entry("HEADGATE_QUEUE_URL", hints.getQueueUrl()),
                        Map.entry("HEADGATE_APPLICATION", spark.getAttrApplicationId()),
                        Map.entry("HEADGATE_JOB_ROLE", jobRole.getRoleArn()),
                        Map.entry("HEADGATE_WORKGROUP", "headgate"), Map.entry("HEADGATE_MAX_VCPU", Integer.toString(settings.maxVcpu())),
                        Map.entry("HEADGATE_WAREHOUSE", "s3://" + lake.getBucketName() + "/warehouse"))).build());
        FargateService.Builder service = FargateService.Builder.create(this, id).cluster(cluster).taskDefinition(task)
                .desiredCount(2).minHealthyPercent(100).circuitBreaker(DeploymentCircuitBreaker.builder().rollback(true).build());
        if (role.equals("api")) {
            service.cloudMapOptions(CloudMapOptions.builder().name("api").dnsRecordType(DnsRecordType.SRV).container(container)
                    .containerPort(PORT).build());
        }
        return service.build();
    }

    /** What each role needs and nothing else. The API cannot start jobs or queries. */
    private void permit(IRole api, IRole controller) {
        Stream.of(api, controller).forEach(role -> {
            table.grantReadWriteData(role);
            hints.grantSendMessages(role);
        });
        lake.grantRead(api);
        api.addToPrincipalPolicy(tables("glue:GetTable"));

        hints.grantConsumeMessages(controller);
        lake.grantReadWrite(controller);
        results.grantReadWrite(controller);
        controller.addToPrincipalPolicy(tables("glue:GetDatabase", "glue:GetTable", "glue:UpdateTable"));
        controller.addToPrincipalPolicy(allow(List.of("emr-serverless:StartJobRun"), spark.getAttrArn()));
        controller.addToPrincipalPolicy(allow(List.of("emr-serverless:GetJobRun"), spark.getAttrArn() + "/jobruns/*"));
        controller.addToPrincipalPolicy(allow(List.of("athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults"),
                formatArn(ArnComponents.builder().service("athena").resource("workgroup").resourceName("headgate").build())));
        controller.addToPrincipalPolicy(PolicyStatement.Builder.create().actions(List.of("iam:PassRole"))
                .resources(List.of(jobRole.getRoleArn()))
                .conditions(Map.of("StringEquals", Map.of("iam:PassedToService", "emr-serverless.amazonaws.com"))).build());
    }

    /** Callers sign their requests with their own role. The gateway checks that, and tells the service who it was. */
    private HttpApi expose(FargateService api, Vpc vpc) {
        SecurityGroup linkGroup = SecurityGroup.Builder.create(this, "LinkGroup").vpc(vpc).build();
        api.getConnections().allowFrom(linkGroup, Port.tcp(PORT), "Only through API Gateway");
        VpcLink link = VpcLink.Builder.create(this, "Link").vpc(vpc).securityGroups(List.of(linkGroup)).build();
        HttpApi gateway = HttpApi.Builder.create(this, "Gateway").apiName("headgate").defaultAuthorizer(new HttpIamAuthorizer())
                .createDefaultStage(false).build();
        gateway.addRoutes(AddRoutesOptions.builder().path("/v1/{proxy+}").methods(List.of(HttpMethod.GET, HttpMethod.PUT, HttpMethod.POST))
                .integration(HttpServiceDiscoveryIntegration.Builder.create("Service", api.getCloudMapService()).vpcLink(link)
                        .parameterMapping(new ParameterMapping().overwriteHeader("x-caller-arn",
                                MappingValue.contextVariable("identity.userArn")))
                        .build()).build());
        HttpStage.Builder.create(this, "Stage").httpApi(gateway).stageName("$default").autoDeploy(true)
                .accessLogSettings(new AccessLogs(new LogGroupLogDestination(
                        LogGroup.Builder.create(this, "AccessLogs").retention(RetentionDays.ONE_MONTH).build()))).build();
        return gateway;
    }

    private void watch() {
        Topic topic = Topic.Builder.create(this, "Alarms").enforceSsl(true).build();
        Metric late = Metric.Builder.create().namespace(NAMESPACE).metricName("LatePeriods").statistic("Maximum")
                .period(Duration.minutes(5)).build();
        List.of(
                // Missing numbers mean that no leader is at work, which is worse than data that is late.
                alarm("DataIsLate", late, 0, 3, TreatMissingData.BREACHING, "Some data is late. GET /v1/datasets/{id}/health says why."),
                alarm("HintsFail", deadLetters.metricApproximateNumberOfMessagesVisible(), 0, 1, TreatMissingData.NOT_BREACHING,
                        "Hints failed ten times. The sweeper still looks after their partitions, but the logs show a bug."),
                alarm("HintsWait", hints.metricApproximateAgeOfOldestMessage(), 300, 2, TreatMissingData.NOT_BREACHING,
                        "Nobody handles hints, or not fast enough.")).forEach(alarm -> alarm.addAlarmAction(new SnsAction(topic)));

        Dashboard dashboard = Dashboard.Builder.create(this, "Dashboard").dashboardName("headgate").build();
        dashboard.addWidgets(graph("Available on time", "Availability"), graph("Checks passed", "Quality"),
                graph("Quick to read", "Usability"), graph("Late periods", "LatePeriods"));
    }

    private Alarm alarm(String id, IMetric metric, int threshold, int periods, TreatMissingData missing, String description) {
        return Alarm.Builder.create(this, id).metric(metric).threshold(threshold).evaluationPeriods(periods)
                .comparisonOperator(ComparisonOperator.GREATER_THAN_THRESHOLD).treatMissingData(missing)
                .alarmDescription(description).build();
    }

    /** One line for every dataset, also for those that are defined later. */
    private static GraphWidget graph(String title, String metric) {
        return GraphWidget.Builder.create().title(title).width(12).left(List.of(SearchExpression.Builder.create()
                .expression("SEARCH('{%s,Dataset} MetricName=\"%s\"', 'Average', 300)".formatted(NAMESPACE, metric)).build())).build();
    }

    /** What cdk-nag warns about and is meant to be like this. */
    private void acknowledge() {
        Validations.of(this).acknowledge(
                accepted("AwsSolutions-IAM5", "Wildcards stand for objects in one bucket, tables of one database, runs of one "
                        + "application and indexes of one table. Only the login to ECR has no resource."),
                accepted("AwsSolutions-S1", "Who reads the lake is recorded by CloudTrail data events, for the whole account."),
                accepted("AwsSolutions-ECS2", "The variables are names and addresses. There are no secrets, because every call is "
                        + "signed with a role."));
    }

    private static Acknowledgment accepted(String rule, String reason) {
        return Acknowledgment.builder().id(rule).reason(reason).build();
    }

    private Bucket.Builder bucket(String id, RemovalPolicy policy) {
        return Bucket.Builder.create(this, id).encryption(BucketEncryption.S3_MANAGED).enforceSsl(true)
                .blockPublicAccess(BlockPublicAccess.BLOCK_ALL).removalPolicy(policy);
    }

    private PolicyStatement tables(String... actions) {
        return allow(List.of(actions), glue("catalog", null), glue("database", settings.database()),
                glue("table", settings.database() + "/*"));
    }

    private String glue(String resource, String name) {
        return formatArn(ArnComponents.builder().service("glue").resource(resource).resourceName(name).build());
    }

    private static PolicyStatement allow(List<String> actions, String... resources) {
        return PolicyStatement.Builder.create().actions(actions).resources(List.of(resources)).build();
    }

    private static Attribute attribute(String name, AttributeType type) {
        return Attribute.builder().name(name).type(type).build();
    }

    private static GatewayVpcEndpointOptions endpoint(GatewayVpcEndpointAwsService service) {
        return GatewayVpcEndpointOptions.builder().service(service).build();
    }
}
