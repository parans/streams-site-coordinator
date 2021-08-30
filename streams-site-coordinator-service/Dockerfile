FROM sdartifact.td.teradata.com:7002/tdc/sles12sp3/openjdk11:11.0.12-tdc1
ARG JAR_FILE

# Add User stream user
RUN groupadd -g 1000 stream
RUN useradd -u 1000 -m  -g 1000 stream -d /home/stream

ENV INSTALLDIR /home/stream

WORKDIR $INSTALLDIR
USER stream

# install the service template
COPY target/cert.p12 /etc/site-coordinator/keystore/
COPY $JAR_FILE streams-site-coordinator.jar

COPY licenses $HOME/licenses

# command to run in the container when it starts up
ENTRYPOINT ["java", "-jar", "streams-site-coordinator.jar"]