package io.github.yasaswinivardhireddy.headgate.infra;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.cdklabs.cdknag.AwsSolutionsChecks;
import io.github.yasaswinivardhireddy.headgate.infra.HeadgateStack.Settings;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import software.amazon.awscdk.App;
import software.amazon.awscdk.PolicyValidationPluginReport;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.assertions.Match;
import software.amazon.awscdk.assertions.Template;

class HeadgateStackTest {

    private static HeadgateStack stack;
    private static Template template;

    @BeforeAll
    static void synthesize() {
        stack = new HeadgateStack(new App(), "Headgate", StackProps.builder().build(), new Settings("1.0.0", "ads", 400));
        template = Template.fromStack(stack);
    }

    @Test
    void followsTheRulesOfAwsSolutions() {
        PolicyValidationPluginReport report = new AwsSolutionsChecks().validateScope(stack);

        assertThat(report.getViolations()).extracting(violation -> violation.getRuleName() + " " + violation.getDescription() + " "
                + violation.getViolatingResources().get(0).getResourceLogicalId()).isEmpty();
    }

    /** The service relies on these names. The stand-in for AWS in the tests creates the same table. */
    @Test
    void keepsTheStateSafe() {
        template.hasResourceProperties("AWS::DynamoDB::Table", Map.of(
                "KeySchema", List.of(Map.of("AttributeName", "pk", "KeyType", "HASH"), Map.of("AttributeName", "sk", "KeyType", "RANGE")),
                "GlobalSecondaryIndexes", List.of(Match.objectLike(Map.of("IndexName", "open", "KeySchema", List.of(
                        Map.of("AttributeName", "openKey", "KeyType", "HASH"), Map.of("AttributeName", "openAt", "KeyType", "RANGE"))))),
                "TimeToLiveSpecification", Map.of("AttributeName", "expires", "Enabled", true),
                "PointInTimeRecoverySpecification", Match.objectLike(Map.of("PointInTimeRecoveryEnabled", true)),
                "DeletionProtectionEnabled", true));
    }

    @Test
    void letsNobodyInWithoutASignature() {
        template.resourceCountIs("AWS::ApiGatewayV2::Route", 3);
        template.allResourcesProperties("AWS::ApiGatewayV2::Route", Map.of("AuthorizationType", "AWS_IAM"));
        template.hasResourceProperties("AWS::ApiGatewayV2::Integration", Map.of("ConnectionType", "VPC_LINK",
                "RequestParameters", Map.of("overwrite:header.x-caller-arn", "$context.identity.userArn")));
        template.allResourcesProperties("AWS::S3::Bucket", Map.of("PublicAccessBlockConfiguration", Map.of("BlockPublicAcls", true,
                "BlockPublicPolicy", true, "IgnorePublicAcls", true, "RestrictPublicBuckets", true)));
    }

    @Test
    void hearsWhenJobsAndChecksEnd() {
        template.hasResourceProperties("AWS::Events::Rule", Map.of("EventPattern", Match.objectLike(Map.of(
                "source", List.of("aws.emr-serverless"),
                "detail", Match.objectLike(Map.of("state", List.of("SUCCESS", "FAILED", "CANCELLED")))))));
        template.hasResourceProperties("AWS::Events::Rule", Map.of("EventPattern", Match.objectLike(Map.of(
                "source", List.of("aws.athena"), "detail", Map.of("workgroupName", List.of("headgate"), "currentState",
                        List.of("SUCCEEDED", "FAILED", "CANCELLED"))))));
        template.hasResourceProperties("AWS::SQS::Queue", Map.of("RedrivePolicy", Match.objectLike(Map.of("maxReceiveCount", 10))));
    }

    @Test
    void costsNothingWhileNoJobRuns() {
        template.hasResourceProperties("AWS::EMRServerless::Application", Map.of("Architecture", "ARM64", "InitialCapacity", Match.absent(),
                "MaximumCapacity", Map.of("Cpu", "400vCPU", "Memory", "1600GB"),
                "AutoStopConfiguration", Map.of("Enabled", true, "IdleTimeoutMinutes", 5)));
    }

    @Test
    void onlyLetsTheControllerPassTheRoleOfTheJobs() {
        Object statement = Match.objectLike(Map.of("Action", "iam:PassRole", "Condition",
                Map.of("StringEquals", Map.of("iam:PassedToService", "emr-serverless.amazonaws.com"))));
        template.hasResourceProperties("AWS::IAM::Policy", Map.of("PolicyDocument",
                Match.objectLike(Map.of("Statement", Match.arrayWith(List.of(statement))))));
    }

    @Test
    void raisesAnAlarmWhenDataIsLateOrNobodyLooks() {
        template.hasResourceProperties("AWS::CloudWatch::Alarm", Map.of("Namespace", "Headgate", "MetricName", "LatePeriods",
                "TreatMissingData", "breaching", "AlarmActions", Match.anyValue()));
        template.resourceCountIs("AWS::CloudWatch::Alarm", 3);
    }
}
