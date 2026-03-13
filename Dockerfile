FROM eclipse-temurin:21

WORKDIR /build

COPY build/libs/CurrencyRatesReactor-0.0.1-SNAPSHOT.jar /build/app.jar

EXPOSE 8081

ENTRYPOINT ["java", "-jar", "app.jar"]