FROM maven:3.9-eclipse-temurin-21 AS deps
WORKDIR /build
COPY pom.xml .
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp test dependency:copy-dependencies -DincludeScope=runtime
FROM deps AS build
COPY src src
RUN --mount=type=cache,target=/root/.m2 mvn -B -ntp test
FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/dependency lib
COPY --from=build /build/target/classes classes
ENTRYPOINT ["java","-Xmx256m","-Dorg.slf4j.simpleLogger.defaultLogLevel=warn","-cp","classes:lib/*","nt132.StreamsApplication"]
