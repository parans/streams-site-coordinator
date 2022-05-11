# Parent project for the Vantage Streams Site Coordinator

Coordinates stream ingest workers and provides a facade to the customer site's cloud objects. Reads Stream definitions
and listens for Stream change requests from Main Coordinator and/or API service and defines work requests for Ingest
Workers. Accepts status updates from Ingest Workers and communicates with Streams State Service to persist them.

Project layout:

- common: code common to the project
- client: client API stubs
- service: the actual service

## Contribution Guidelines

[Vantage Streams - Contribution Guidelines](https://teraworks.teradata.com/display/TDMCLOUD/Vantage+Streams+-+Contribution+Guidelines)

### Commit Message Format

The **first commit message** included in a PR should follow the **Conventional Commit** format and include the corresponding **JIRA number**.

When you squash and merge your changes, ensure the **first commit message** is used for the squashed commit message

---

References

- `.githooks/commit-msg` for details on valid types and length
- [Conventional Commit Spec](https://www.conventionalcommits.org/en/v1.0.0/)

---

Setup your local Git Hooks to make use of commit-msg lint checker on each commit:

```sh
git config core.hooksPath .githooks
```

## Maven Developer Guide

[Using Maven for Vantage Streams Development](https://teraworks.teradata.com/display/TDMCLOUD/Using+Maven+for+Vantage+Streams+Development)

## Profile

jenkins: Runs all phases

localBuild (default): Runs all phases except (License download, Certificate download from S3 & Docker image creation)

Note: A specific profile can be enabled by the following switch "-P" for e.g. mvn -P jenkins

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

Swagger Test UI - [http://localhost:8443/swagger-ui.html](https://localhost:8443/swagger-ui.html)

Note: The following is only for the Jenkins profile as localBuild profile skips the following phases.
The project is configured to pull the base docker image of openjdk 11 from
sdartifact.td.teradata.com:7002 while building the docker image of the current project build. We can
either do a docker login using the following command:

```bash
docker login -u {quick_look_id} -p {password} sdartifact.td.teradata.com:7002
```

Or skip the docker image build step using the following command:

```bash
mvn -P jenkins -Ddockerfile.skip=true clean install
```

Also as part of the jenkins profile, it pulls the private certificate used for enabling TLS
from S3 bucket of the Dev environment. Hence, we need to export our AWS Dev account's credentials before
running the command to compile the project in our local system.

Please note that the certificate is required for the Docker build
Alternatively, you can skip that by adding the following parameters:

```bash
mvn -p Jenkins -Ddockerfile.skip=true -Dstreams.s3.phase=none clean install
```

Or skip unit tests and build the docker image using the following command:

```bash
mvn clean install -DskipTests -P jenkins
```

To push your image to your ECR repo:

prerequisite: Docker CLI and AWS CLI is required

1. set your AWS credentials
1. authenticate docker client to target ECR (see example below)

   ```bash
   aws ecr get-login-password --region us-west-2 | docker login --username AWS --password-stdin 839396675571.dkr.ecr.us-west-2.amazonaws.com
   ```

1. use the helper script in "./tools/ecr_image_push.sh" (see example below)

```bash
./tools/ecr_image_push.sh "1.21.1-SNAPSHOT" "developer/site-coordinator" "1.21.1-dev"
```

## How to enable TLS in localhost

**Step 1**: If you want to run it with TLS enabled, then you need to generate the keystore certificate.
You can generate the keystore certificate by running the shell script:

```bash
streams-site-coordinator-service/operations/pkcs12-cert-generator.sh
```

### NOTE

Export your AWS credentials before running the script as it fetches the pem encoded certificates
stored in secrets manager.

**Step 2**: Copy the generated __cert.p12__ to **_streams-site-coordinator-service/src/main/resources_**.

**Step 3**: Update the below properties in the **application.properties**:

```bash
server.ssl.enabled=true
server.ssl.key-store-password=copy_password_printed_by_bash_script
```

The keystore password will be printed on executing the script **_streams-site-coordinator-service/operations/keystore-generator.sh_**
As TLS is enabled, site-coordinator has been configured to start on the port number 8443

## How to build changes from streams-site-coordinator-common module

```bash
cd to streams-site-coordinator-common folder
run mvn clean install , installs the new changes to local maven repository(This should be done to pick up the changes)
```

Change the version in the pom.xml file of streams-site-coordinator-service folder
To build on jenking push the common jar to `https://sdartifact.td.teradata.com/artifactory/list/dependencies-snapshot-sd/com/teradata/streams/streams-site-coordinator-common/` location

Swagger Test UI - [https://localhost:8443/swagger-ui.html](http://localhost:8443/swagger-ui.html)

## How to setup a particular profile in localhost

While running in local we can set the appropriate values in the **application.properties** and build the project using **_mvn clean install_**
While deployment, in the task definition we can specify the profile by setting the SPRING_PROFILES_ACTIVE to the appropriate stage as a container environment variable.
(in our case: **dev** will map to _application-dev.properties_, **stable** will map it to _application-stable.properties_, so on.)
While running in local, you can choose a particular profile by passing **_-Dspring.profiles.active_** while running the project, like this:

```bash
mvn  -Dspring.profiles.active=dev spring-boot:run
```

Or you can also set the property **spring.profiles.active=some_profile** in the **application.properties** to use a specific profile instead of the default
and then run mvn clean install, to reflect that in the docker image that is built as a part of maven build.

## How to authenticate APIs in the Local environment

- For APIs with `Basic Authentication`:
  use dummy service user credentials from the application.properties file.

```bash
service.user.name = dummy-username
service.user.password = dummy-password
```

If you want to test with actual service user credentials, update the above properties. Also,
encode the service user password with [sha256 encoder](https://emn178.github.io/online-tools/sha256.html) and
set the encoded value in

```bash
service.user.password.encoded = <sha256-encoded-serviceuser-password>
```

- For APIs with `OAuth` enabled:
  Use service user Bearer token. Curl command to generate the JWT token can be found in
  the `Aws Dev secrets manager` with the secret name `StreamsCustomersForTesting`. Set the service username in
  the `service.user.name` property in the application.properties.
  
NOTE: update oauth2 resource server properties to point to the correct SSO environment
spring.security.oauth2.resourceserver.jwt.issuer-uri = <SSO-URL>
spring.security.oauth2.resourceserver.jwt.jwk-set-uri = <SSO-URL>/pf/JWKS


## Kubernetes deployment on GCP
Please follow instructions listed in the following wiki page to setup your developer environment.
https://teraworks.teradata.com/pages/viewpage.action?spaceKey=TDMCLOUD&title=Getting+Started+in+GKE

Use the following command to set default admin roles for cluster. *REQUIRED* step until roles are automatically 
generated upon provisioning. JIRA:
```kubectl create clusterrolebinding add-on-cluster-admin --clusterrole=cluster-admin --serviceaccount=<your-namespace>:default```

### Pushing to GCR:
Build Docker image: ```mvn -P jenkins clean install -Dkeystore.password=changeit -DskipTests```

Tag Docker image: ```docker tag sdartifact.td.teradata.com:7001/streams-service/streams-site-coordinator-service:<generated-tag> gcr.io/vantage-streams-dev/<your-image-path>:<your-tag>```

Push Docker image: ```docker push gcr.io/vantage-streams-dev/<your-image-path>:<your-tag>```


## Use workload identity for site coordinator
1. Get credentials for the cluster: ```gcloud container clusters get-credentials <cluster-name>```
2. Create a namespace to use for the K8s service account or use the default or existing namespace: ```kubectl create namespace streams```
3. Create a K8s service account for site coordinator to use:
```kubectl create serviceaccount <K8s_service_account> --namespace streams```
4. Create an IAM service account or use an existing one. The service account has to have **Secret Manager Secret Accessor** role.
```gcloud iam service-accounts create <service_account> --project=<project_id>```
5. If the service account does not have required role, ask security team to add it.
6. Allow the Kubernetes service account to impersonate the IAM service account (need to ask security team to do it: hal.lee@teradata.com):
```gcloud iam service-accounts add-iam-policy-binding <service_account>@<project_id>.iam.gserviceaccount.com --role roles/iam.workloadIdentityUser --member "serviceAccount:<project_id>.svc.id.goog[streams/<K8s_service_account>]"```
7. Annotate the Kubernetes service account with the email address of the IAM service account:
```kubectl annotate serviceaccount <K8s_service_account> --namespace streams iam.gke.io/gcp-service-account=<service_account>@<project_id>.iam.gserviceaccount.com```
8. Update StatefulSet to use the K8s service account:
```yaml
spec: 
     serviceAccountName: <K8s_service_account>
```
### [Reference](https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity#authenticating_to)
