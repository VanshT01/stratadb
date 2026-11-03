FROM eclipse-temurin:21-jdk AS build
WORKDIR /src
COPY .mvn .mvn
COPY mvnw pom.xml ./
RUN ./mvnw -B -q dependency:go-offline
COPY src src
RUN ./mvnw -B -q package -DskipTests

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /src/target/stratadb-*.jar stratadb.jar
VOLUME /data
# 6380: Redis protocol (redis-cli, client libraries). $PORT (default 8080): browser playground.
EXPOSE 6380 8080
# A 1 MB memtable makes flushes and compactions visible in the playground.
CMD ["sh", "-c", "exec java -XX:MaxRAMPercentage=75 -jar stratadb.jar --dir /data --port 6380 --http-port ${PORT:-8080} --memtable-mb 1"]
