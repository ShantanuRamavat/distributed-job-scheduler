# syntax=docker/dockerfile:1.7
# Builds either Spring Boot app:  docker build --build-arg MODULE=api .   (or MODULE=worker)

FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY gradlew settings.gradle.kts build.gradle.kts gradle.properties ./
COPY gradle gradle
COPY core/build.gradle.kts core/
COPY api/build.gradle.kts api/
COPY worker/build.gradle.kts worker/
RUN sed -i 's/\r$//' gradlew && chmod +x gradlew
# Resolve dependencies in their own layer so source edits don't re-download them.
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon -q :api:dependencies :worker:dependencies > /dev/null
COPY core/src core/src
COPY api/src api/src
COPY worker/src worker/src
ARG MODULE=api
RUN --mount=type=cache,target=/root/.gradle ./gradlew --no-daemon -q :${MODULE}:bootJar -x test \
 && cp ${MODULE}/build/libs/*.jar /app.jar

FROM eclipse-temurin:21-jre
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 app
WORKDIR /app
COPY --from=build /app.jar /app/app.jar
USER app
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75 -XX:+ExitOnOutOfMemoryError -Djava.awt.headless=true"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/app.jar"]
