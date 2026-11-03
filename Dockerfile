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
EXPOSE 6380
ENTRYPOINT ["java", "-jar", "stratadb.jar", "--dir", "/data", "--port", "6380"]
