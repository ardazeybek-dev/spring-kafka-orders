# One Dockerfile for both services: docker build --build-arg SERVICE=order-service .
FROM eclipse-temurin:17-jdk AS build
WORKDIR /src

# Poms first, so the dependency download is cached until a pom changes.
COPY mvnw pom.xml ./
COPY .mvn .mvn
COPY order-service/pom.xml order-service/
COPY inventory-service/pom.xml inventory-service/
RUN chmod +x mvnw && ./mvnw -B -q dependency:go-offline

COPY order-service/src order-service/src
COPY inventory-service/src inventory-service/src
ARG SERVICE
RUN ./mvnw -B -q -pl ${SERVICE} package -DskipTests && cp ${SERVICE}/target/${SERVICE}-*.jar /app.jar

FROM eclipse-temurin:17-jre
COPY --from=build /app.jar /app.jar
ENTRYPOINT ["java", "-jar", "/app.jar"]
