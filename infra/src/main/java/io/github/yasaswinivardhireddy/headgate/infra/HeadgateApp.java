package io.github.yasaswinivardhireddy.headgate.infra;

import io.github.cdklabs.cdknag.AwsSolutionsChecks;
import io.github.yasaswinivardhireddy.headgate.infra.HeadgateStack.Settings;
import java.util.Optional;
import software.amazon.awscdk.App;
import software.amazon.awscdk.StackProps;
import software.amazon.awscdk.Validations;

/** Use it with {@code cdk deploy -c version=1.0.0}, after an image with that tag was pushed to the ECR repository headgate. */
public final class HeadgateApp {

    private HeadgateApp() {
    }

    public static void main(String[] args) {
        App app = new App();
        Validations.of(app).addPlugins(new AwsSolutionsChecks(app));
        Settings settings = new Settings(context(app, "version", "1.0.0"), context(app, "database", "ads"),
                Integer.parseInt(context(app, "maxVcpu", "400")));
        new HeadgateStack(app, "Headgate", StackProps.builder().description("Job management for an advertising data lake").build(), settings);
        app.synth();
        System.exit(0); // Maven would wait for the process that the CDK runs in.
    }

    private static String context(App app, String name, String otherwise) {
        return Optional.ofNullable(app.getNode().tryGetContext(name)).map(Object::toString).orElse(otherwise);
    }
}
