FROM eclipse-temurin:21-jdk AS build

WORKDIR /app

COPY . .

RUN ./build.sh


FROM eclipse-temurin:21-jre AS runtime

WORKDIR /app

COPY --from=build /app/bulletinboard.jar app.jar
COPY --from=build /app/bcprov-jdk18on-1.87.jar bcprov.jar

ENV ROLE=server

ENTRYPOINT ["java", "-cp", "app.jar:bcprov.jar", "Main"]
