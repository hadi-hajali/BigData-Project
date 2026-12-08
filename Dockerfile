FROM eclipse-temurin:17-jdk-jammy AS build
ARG SBT_VERSION=1.10.7
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl tar gzip && rm -rf /var/lib/apt/lists/* \
    && curl -fsSL "https://github.com/sbt/sbt/releases/download/v${SBT_VERSION}/sbt-${SBT_VERSION}.tgz" -o /tmp/sbt.tgz \
    && mkdir -p /opt/sbt && tar -xzf /tmp/sbt.tgz -C /opt/sbt --strip-components=1 \
    && rm /tmp/sbt.tgz
ENV PATH="/opt/sbt/bin:${PATH}"
WORKDIR /workspace
COPY build.sbt ./
COPY project ./project
COPY src ./src
RUN sbt -batch clean assembly

FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu AS runtime
USER root
RUN mkdir -p /opt/smart-iot /checkpoints \
    && chown -R spark /checkpoints
COPY --from=build /workspace/target/scala-2.12/smart-iot-monitoring-assembly-0.1.0.jar /opt/smart-iot/app.jar
USER spark
WORKDIR /opt/smart-iot
