FROM sdartifact.td.teradata.com:7002/tdc/sles12sp3/openjdk11:11.0.10-tdc1
ARG JAR_FILE
COPY Dockerfile src/main/resources/cert.p12* /etc/site-coordinator/keystore/
COPY $JAR_FILE streams-site-coordinator.jar
COPY licenses $HOME/licenses
ENTRYPOINT ["java", "-jar", "/streams-site-coordinator.jar"]
