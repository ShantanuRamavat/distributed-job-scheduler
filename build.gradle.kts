plugins {
    id("org.springframework.boot") version "3.5.16" apply false
    id("io.spring.dependency-management") version "1.1.7" apply false
}

// Integration tests start real PostgreSQL and Kafka containers. Run one module's tests at a time
// so a laptop's Docker isn't asked to start every container at once.
abstract class DockerTestsService : BuildService<BuildServiceParameters.None>

val dockerTests = gradle.sharedServices.registerIfAbsent("dockerTests", DockerTestsService::class) {
    maxParallelUsages.set(1)
}

allprojects {
    group = "com.jobscheduler"
    version = "0.1.0"
    repositories { mavenCentral() }
}

subprojects {
    apply(plugin = "java")
    apply(plugin = "io.spring.dependency-management")

    extensions.configure<JavaPluginExtension> {
        toolchain { languageVersion.set(JavaLanguageVersion.of(21)) }
    }

    extensions.configure<io.spring.gradle.dependencymanagement.dsl.DependencyManagementExtension> {
        imports {
            mavenBom(org.springframework.boot.gradle.plugin.SpringBootPlugin.BOM_COORDINATES)
            mavenBom("org.testcontainers:testcontainers-bom:1.21.4")
        }
    }

    // Load Mockito as a javaagent instead of letting it self-attach (required on newer JDKs,
    // and self-attach fails on Windows when the path contains spaces).
    val mockitoAgent = configurations.create("mockitoAgent")

    dependencies {
        "testRuntimeOnly"("org.junit.platform:junit-platform-launcher")
        mockitoAgent("org.mockito:mockito-core") { isTransitive = false }
    }

    tasks.withType<JavaCompile> {
        options.encoding = "UTF-8"
        options.compilerArgs.addAll(listOf("-parameters", "-Xlint:unchecked"))
    }

    tasks.withType<Test> {
        useJUnitPlatform()
        usesService(dockerTests)
        jvmArgumentProviders.add(CommandLineArgumentProvider { listOf("-javaagent:${mockitoAgent.asPath}") })
        testLogging {
            events("passed", "failed", "skipped")
            exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        }
    }
}
