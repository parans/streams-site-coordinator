# Vantage Streams Site Coordinator Service

Coordinates stream ingest workers and provides a facade to the customer site's cloud objects. Reads Stream definitions
and listens for Stream change requests from Main Coordinator and/or API service and defines work requests for Ingest
Workers. Accepts status updates from Ingest Workers and communicates with Streams State Service to persist them.

## Prerequisites

Java 11 Maven

## Building the project

## Running the project

This section describes steps to run streaming services on your local setup. Running streams locally
involves mocking many components the site coordinator and workers interact with such as SQL engine, Query grid and CoordinatorManager.

Export these environment variables. The spring profiles env variables activates application.integration properties file

```bash
export SPRING_PROFILES_ACTIVE=integration
```

Build the Site Coordinator

```bash
mvn clean install -s settings.xml -DskipTests
```

Run the site coordinator. Site coordinator runs on localhost:8443

```bash

java -jar -Dservice.user.name=<service-username> -Dservice.user.password=<service-password> -Dspring.security.oauth2.resourceserver.jwt.service-user.client-id=<client-id> -Dspring.security.oauth2.resourceserver.jwt.service-user.client-secret=<client-secret> -Dservice.user.password.encoded=<encoded-password> -Dsite-coordinator.site.worker.image.name=<ingest-worker-image> -Dsite-coordinator.site.worker.image.tag=<image-tag> ./target/streams-site-coordinator-service-<version>-SNAPSHOT.jar

```
Acess site coordinator swagger at

```bash
https://localhost:8443/streams-site-coordinator/swagger-ui/index.html
```

Initialize docker swarm

```bash
docker swarm init
```

Before starting a stream make sure to bring up mock SQLE server. Follow the README in streams-sqle-mock-server repository

### Steps to verify workers

After starting a stream, check if worker is up

```bash
docker service ls
```

Tail worker logs

```bash
docker service logs <service-name> --follow
```

## Running tests
