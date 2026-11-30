FROM maven:3.9.9-eclipse-temurin-11 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q -DskipTests dependency:go-offline
COPY src ./src
RUN mvn -q -DskipTests package

FROM flink:1.18.1-scala_2.12
COPY --from=build /src/target/try-flink-job.jar /opt/flink/usrlib/try-flink-job.jar
