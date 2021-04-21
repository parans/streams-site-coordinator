# Parent project for the Vantage Streams Site Coordinator

Coordinates stream ingest workers and provides a facade to the customer site's cloud objects. Reads Stream definitions
and listens for Stream change requests from Main Coordinator and/or API service and defines work requests for Ingest
Workers. Accepts status updates from Ingest Workers and communicates with Streams State Service to persist them.

Project layout:

- common: code common to the project
- client: client API stubs
- service: the actual service

Setup your local Git Hooks to make use of commit-msg lint checker on each commit:

```sh
git config core.hooksPath .githooks
```

## Contribution Guidelines

[Vantage Streams - Contribution Guidelines](https://teraworks.teradata.com/display/TDMCLOUD/Vantage+Streams+-+Contribution+Guidelines)

### Commit Message Format

The **first commit message** included in a PR should follow the *Conventional Commit* format and include the corresponding *JIRA number*.

Ref: [Conventional Commit Spec](https://www.conventionalcommits.org/en/v1.0.0/)

## Maven Developer Guide

[Using Maven for Vantage Streams Development](https://teraworks.teradata.com/display/TDMCLOUD/Using+Maven+for+Vantage+Streams+Development)

## Test it out

```bash
#Clone project
mkdir -p ~/workspace
cd ~/workspace/
git clone https://github.td.teradata.com/vantage-streams/streams-site-coordinator.git
cd streams-site-coordinator

#Compile and Run
mvn clean install && \
mvn  spring-boot:run -pl streams-site-coordinator-service

```
Note: The project is configured to pull the base docker image of openjdk 11 from
sdartifact.td.teradata.com:7002 while building the docker image of the current project build. We can
either do a docker login using the following command:

```
docker login -u {quick_look_id} -p {password} sdartifact.td.teradata.com:7002
```

Or skip the docker image build step using the following command:

```
mvn -Ddockerfile.skip=true clean install
```

Swagger Test UI - [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html)

## Docker build 

Login to artifactory 
``` 
docker login sdartifact.td.teradata.com:7002
```
use your quicklook id and password


build the docker image using 
```
docker build -t streams-site-coordinator-service  .
```

and run the project

```
docker compose down && docker compose up -d --remove-orphans
```

Swagger Test UI - [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html)