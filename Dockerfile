FROM eclipse-temurin:21-jre

WORKDIR /app

# Copiamos el layout de Quarkus (quarkus-run.jar + libs)
COPY target/quarkus-app /app

EXPOSE 8080

ENTRYPOINT ["java", "-jar", "quarkus-run.jar"]
