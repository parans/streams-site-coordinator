#!/bin/sh
set +x
SERVICE_USER_NAME=$1 # service user name
SERVICE_USER_PASSWORD=$2 # service user password
JWT_CLIENT_ID=$3 # IDP client id for password grant
JWT_CLIENT_SECRET=$4 # IDP client id for password grant
SERVICE_USER_PASSWORD_ENCODED=$5 # service user encoded password
SITE_COORDINATOR_JAR=${6:-''} #e.g. Site coordinator JAR

if [ -z "$SITE_COORDINATOR_JAR" ]; then
    SITE_COORDINATOR_JAR=$(find streams-site-coordinator-service/target -name 'streams-site-coordinator-service-*.jar')
fi
echo SITE_COORDINATOR_JAR: $SITE_COORDINATOR_JAR

#Running the SC deploy script as non blocking
java -jar -Dspring.profiles.active=integration -Dservice.user.name=$SERVICE_USER_NAME \
-Dservice.user.password=$SERVICE_USER_PASSWORD -Dspring.security.oauth2.resourceserver.jwt.service-user.client-id=$JWT_CLIENT_ID \
-Dspring.security.oauth2.resourceserver.jwt.service-user.client-secret=$JWT_CLIENT_SECRET \
-Dservice.user.password.encoded=$SERVICE_USER_PASSWORD_ENCODED \
$SITE_COORDINATOR_JAR > /dev/null 2>&1 &

#store the pid of the SC process
SC_PID=$!

#run the mock sqle server
docker run -d -p 1025:1025 --name tdc-lite \
-e SC_BASIC_AUTH_USERNAME=$SERVICE_USER_NAME \
-e SC_BASIC_AUTH_PASSWORD=$SERVICE_USER_PASSWORD \
sdartifact.td.teradata.com:7001/streams-service/streams-sqle-mock-server:1.0 > /dev/null 2>&1

#wait for the process to come up
sleep 30s

#virtualenv and pytest
cd tests && pip3 install -U virtualenv \
&& python3 -m virtualenv venv \
&& . venv/bin/activate \
&& pip3 install pytest \
&& pip3 install requests

export SERVICE_USER_NAME=$SERVICE_USER_NAME
export SERVICE_USER_PASSWORD=$SERVICE_USER_PASSWORD
export CLIENT_ID=$JWT_CLIENT_ID
export CLIENT_SECRET=$JWT_CLIENT_SECRET
export ENCODED_PASSWORD=$SERVICE_USER_PASSWORD_ENCODED


#run the integration tests
pytest

TEST_STATUS_CODE=$?

#deactivate virtualenv
deactivate

#sleep for some time after the test
sleep 5s

#kill the Site coordinator
kill -9 $SC_PID > /dev/null 2>&1

#kill the mock sqle server
docker kill tdc-lite

#rm docker container
docker rm tdc-lite

#return this exit code, exit code 0 means tests are successful
exit $TEST_STATUS_CODE
