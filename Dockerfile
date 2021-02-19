FROM sdartifact.td.teradata.com:7002/tdc/sles12sp3/openjdk11:11.0.9-tdc1

# Add User stream user
RUN groupadd -g 1000 stream
RUN useradd -u 1000 -m  -g 1000 stream -d /home/stream

ENV INSTALLDIR /home/stream
ENV SERVICE_NAME "streams-site-coordinator-service"
ENV LOGFILE  "$INSTALLDIR/log4j2.xml"
ENV SERVICE_VERSION "1.0.0"


# install the service template
COPY streams-site-coordinator-service/target/streams-site-coordinator-service-1.0.0-SNAPSHOT.jar $INSTALLDIR/${SERVICE_NAME}-${SERVICE_VERSION}.jar
COPY log4j2.xml $INSTALLDIR/log4j2.xml

WORKDIR $INSTALLDIR
USER stream

# command to run in the container when it starts up
ENTRYPOINT exec  "java" "-Dlog4j.configurationFile=${LOGFILE}"  -DSERVICE_NAME=${SERVICE_NAME}} \
            -DSERVICE_VERSION=${SERVICE_VERSION} "-jar"  "${SERVICE_NAME}-${SERVICE_VERSION}.jar"
