FROM azul/zulu-openjdk:11
ARG JAR_FILE
COPY $JAR_FILE streams-site-coordinator.jar
ENTRYPOINT ["java", "-jar", "/streams-site-coordinator.jar"]
