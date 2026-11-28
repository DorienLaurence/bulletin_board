FROM eclipse-temurin:21-jdk AS build

WORKDIR /app

COPY . .

RUN ./build.sh


FROM eclipse-temurin:21-jre AS runtime

WORKDIR /app

COPY --from=build /app/bulletinboard.jar app.jar

ENV ROLE=server

ENTRYPOINT ["java", "-jar", "app.jar"]
