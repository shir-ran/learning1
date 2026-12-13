# Lesson 15 — CI and repeatable AWS deployment

Build a CI gate for the order service, then trace a passing revision from a
Maven build through a Docker image in ECR to an ECS task definition.

## Exercise A — Run Maven in GitHub Actions

Add a workflow under `.github/workflows/` for pull requests and manual runs.
Use a GitHub-hosted Ubuntu runner, Java 21 (Temurin), and Maven dependency
caching. Give the job read access to repository contents.

Run `mvn --batch-mode clean verify`. Testcontainers starts Kafka and
PostgreSQL for the integration tests. Set `OUTBOX_RELAY_ENABLED=false` for this
job because the integration tests call the relay explicitly and need to
control when each publish attempt happens.

The first check is a passing Maven job. Look for the test summary and the
Spring Boot JAR under `target/`. If it fails, open the failed step and
record the first useful error. Keep this workflow focused on CI while
learning how the release steps fit together.

## Exercise B — Build the image from the verified JAR

Add the Docker build after the Maven step in the same job. The existing
Dockerfile copies `target/order-service-0.0.1-SNAPSHOT.jar` into the image,
so both steps should use the same checkout and workspace. Use the commit
SHA as the image tag and verify a failing Maven step blocks the image build.

## Exercise C — Connect the image to AWS

Write down the AWS region, ECR repository, ECS cluster, task definition family,
and execution role for the deployment you practiced. Identify the runtime
settings, secret references, networking, and logging the task needs.

For an authorized release, push the tested image to ECR, record the image
digest, and reference that digest in a new ECS task definition revision.
Use the existing Fargate smoke-test approach and verify the task result and
logs before cleaning up temporary resources. A release needs authorized AWS
access and can incur charges. Keep the release step manual for this lab.

For rollback, identify the previous working image digest and task definition
revision. Re-run that revision for a one-off task, or update the ECS service
to use it if you are working with a service.

## Publish the CI-built image to Amazon ECR

This manual release uses the image from a successful GitHub Actions run. Start
Docker Desktop and use an AWS CLI profile with access to the existing ECR
repository. The commands below use `learning-developer`, `us-east-1`, and
`order-service`.


### 1. Build and export the verified image

The GitHub Actions runner runs these commands in order:

```bash
mvn --batch-mode clean verify
docker build --tag "order-service:${GITHUB_SHA}" .
docker save --output order-service.tar "order-service:${GITHUB_SHA}"
```

Maven cleans the workspace, runs the tests, and packages the Spring Boot JAR.
The Dockerfile copies that JAR into the image in the same job. CI disables
automatic outbox polling so the tests can control the relay. Docker tags the
image with the tested revision, then saves the image and its layers as a TAR.
The workflow uploads it as the `order-service-<SHA>` artifact.

### 2. Download, extract, and load the image

Download the ZIP from **Artifacts** on the successful run. With Docker Desktop
running, open PowerShell and paste the SHA from the artifact name when prompted.

```powershell
Set-Location "$env:USERPROFILE\Downloads"
$imageTag = Read-Host 'Paste the SHA from the artifact name'
$artifactFolder = ".\order-service-${imageTag}"

Expand-Archive -LiteralPath "$artifactFolder.zip" -DestinationPath $artifactFolder
docker load --input "$artifactFolder\order-service.tar"
if ($LASTEXITCODE -ne 0) { throw 'Could not load the CI image' }
```

`Expand-Archive` unpacks the ZIP. `docker load` imports the image into the
local Docker engine. The tag in `Loaded image: order-service:<SHA>` should
match the SHA in the GitHub artifact name.

### 3. Push to ECR and verify the digest

If the CLI session has expired, refresh it with
`aws login --profile learning-developer`. The commands target the existing
`order-service` repository in `us-east-1`.

```powershell
$awsProfile = 'learning-developer'
$awsRegion = 'us-east-1'
$repositoryName = 'order-service'

$repositoryUri = aws ecr describe-repositories `
    --repository-names $repositoryName --region $awsRegion --profile $awsProfile `
    --query 'repositories[0].repositoryUri' --output text
if ($LASTEXITCODE -ne 0 -or $repositoryUri -notmatch '/') {
    throw 'Could not resolve the ECR repository'
}

$registry = ($repositoryUri -split '/')[0]
$ecrImage = "${repositoryUri}:${imageTag}"

aws ecr get-login-password --region $awsRegion --profile $awsProfile |
    docker login --username AWS --password-stdin $registry
if ($LASTEXITCODE -ne 0) { throw 'Could not sign Docker into ECR' }

docker tag "order-service:${imageTag}" $ecrImage
if ($LASTEXITCODE -ne 0) { throw 'Could not tag the loaded image' }

docker push $ecrImage
if ($LASTEXITCODE -ne 0) { throw 'Could not push the image to ECR' }

$imageDigest = aws ecr describe-images `
    --repository-name $repositoryName --image-ids "imageTag=$imageTag" `
    --region $awsRegion --profile $awsProfile `
    --query 'imageDetails[0].imageDigest' --output text
if ($LASTEXITCODE -ne 0 -or $imageDigest -notmatch '^sha256:[0-9a-f]{64}$') {
    throw 'Could not verify the ECR image digest'
}

$releaseImage = "${repositoryUri}@${imageDigest}"
$releaseImage
```

`describe-repositories` resolves the registry and repository address. The login
pipeline passes a temporary token directly to Docker. `docker tag` assigns the
ECR address to the loaded image, and `docker push` uploads it.
`describe-images` retrieves the digest that should match the final digest in
the push output. The GitHub artifact digest identifies the downloaded archive.
The commit SHA identifies the tested revision, and the ECR digest identifies
the container image manifest ECS pulls.

### 4. Preview and execute the CloudFormation change set

From the project root, use the [Session 15 template](infra/session-15/template.yaml).
Its `order-service` image is `${RepositoryUri}@${ImageDigest}`, and the relay is
enabled. The template reuses physical resource names from Session 10. Complete
that lab's cleanup before creating this stack.

```powershell
$stackName = 'order-service-learning-session-15'
$parameterName = '/order-service/learning/session-15/db-password'

aws cloudformation validate-template `
    --template-body file://infra/session-15/template.yaml `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Template validation failed' }

$accountId = aws sts get-caller-identity --profile $awsProfile --query Account --output text
if ($LASTEXITCODE -ne 0) { throw 'Could not resolve the AWS account' }

$executionRoleArn = "arn:aws:iam::${accountId}:role/ecsTaskExecutionRole"
$parameterArn = "arn:aws:ssm:${awsRegion}:${accountId}:parameter${parameterName}"

aws cloudformation deploy `
    --template-file infra/session-15/template.yaml --stack-name $stackName `
    --parameter-overrides "ExecutionRoleArn=$executionRoleArn" "RepositoryUri=$repositoryUri" `
        "ImageDigest=$imageDigest" "DbPasswordParameterArn=$parameterArn" "LogRetentionDays=1" `
    --no-execute-changeset --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Could not create the change set' }

$changeSets = aws cloudformation list-change-sets --stack-name $stackName `
    --region $awsRegion --profile $awsProfile --query Summaries --output json |
    ConvertFrom-Json
$changeSets | Format-List ChangeSetName, ChangeSetId, Status, ExecutionStatus

$changeSetName = Read-Host 'Paste the ChangeSetName to review'
aws cloudformation describe-change-set --stack-name $stackName `
    --change-set-name $changeSetName --region $awsRegion --profile $awsProfile `
    --query '{Execution:ExecutionStatus,Changes:Changes[].ResourceChange}' --output json
```

Validation checks the template structure. `--no-execute-changeset` prepares the
deployment for review. For a new stack, check that the change set is
`AVAILABLE` and proposes three additions: the ECS cluster, CloudWatch log group,
and ECS task definition.

```powershell
aws cloudformation execute-change-set --stack-name $stackName `
    --change-set-name $changeSetName --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Could not execute the change set' }

aws cloudformation wait stack-create-complete --stack-name $stackName `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Check the stack Events tab' }

$stack = aws cloudformation describe-stacks --stack-name $stackName `
    --region $awsRegion --profile $awsProfile `
    --query 'Stacks[0]' --output json | ConvertFrom-Json
$clusterName = ($stack.Outputs | Where-Object OutputKey -eq 'ClusterName').OutputValue
$taskDefinitionArn = ($stack.Outputs | Where-Object OutputKey -eq 'TaskDefinitionArn').OutputValue
$logGroupName = ($stack.Outputs | Where-Object OutputKey -eq 'LogGroupName').OutputValue

$containers = aws ecs describe-task-definition --task-definition $taskDefinitionArn `
    --region $awsRegion --profile $awsProfile `
    --query 'taskDefinition.containerDefinitions' --output json | ConvertFrom-Json
$registeredImage = ($containers | Where-Object name -eq 'order-service').image
if ($registeredImage -ne $releaseImage) { throw 'Task definition image does not match ECR' }
```

Use the stack name and the short change set name together. This is the form
that worked with the lab's stack-scoped permissions. The waiter confirms stack
creation. The final comparison checks that ECS registered the expected digest
before a container starts.

### 5. Create the lab password and run one smoke task

Run the following once to create a Standard `SecureString`. If the Session 15
parameter already exists, reuse it. ECS injects the same value into PostgreSQL,
the Spring app, and the smoke-test container.

```powershell
$labDbPassword = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
try {
    aws ssm put-parameter --name $parameterName --type SecureString --tier Standard `
        --value $labDbPassword --region $awsRegion --profile $awsProfile
    if ($LASTEXITCODE -ne 0) { throw 'Could not create the lab password parameter' }
} finally {
    Remove-Variable labDbPassword
}
```

Set `$subnetId` and `$securityGroupId` using the
[Session 8 networking steps](lessons/08-multi-container-fargate-integration.md#exercise-e--run-exactly-one-integration-task).
The task uses a public subnet with outbound access to pull images and reach
AWS APIs. The smoke test reaches Spring over localhost within the task.

```powershell
if ($subnetId -notmatch '^subnet-[0-9a-f]+$' -or $securityGroupId -notmatch '^sg-[0-9a-f]+$') {
    throw 'Set the lab subnet and security group IDs before launching'
}

$network = "awsvpcConfiguration={subnets=[$subnetId],securityGroups=[$securityGroupId],assignPublicIp=ENABLED}"
$run = aws ecs run-task --cluster $clusterName --task-definition $taskDefinitionArn `
    --launch-type FARGATE --count 1 --network-configuration $network `
    --region $awsRegion --profile $awsProfile --output json | ConvertFrom-Json
if (-not $run.tasks) {
    $run.failures | Format-List
    throw 'ECS did not start the smoke task'
}

$taskArn = $run.tasks[0].taskArn
$taskArn

aws ecs wait tasks-stopped --cluster $clusterName --tasks $taskArn `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Check the task status before continuing' }

$task = aws ecs describe-tasks --cluster $clusterName --tasks $taskArn `
    --region $awsRegion --profile $awsProfile --query 'tasks[0]' --output json |
    ConvertFrom-Json
$task.stoppedReason
$task.containers | Format-Table name, exitCode, imageDigest
($task.containers | Where-Object name -eq 'order-service').imageDigest -eq $imageDigest

$taskId = ($taskArn -split '/')[-1]
aws logs get-log-events --log-group-name $logGroupName `
    --log-stream-name "ecs/smoke-test/$taskId" --region $awsRegion `
    --profile $awsProfile --query 'events[].message' --output text
```

The waiter checks that the task stopped. The container status and logs establish
whether it passed. Expect exit code `0` for `smoke-test`, a `True` digest
comparison, and `PASS: projection found in PostgreSQL` in the logs. Save the CI
run link, source SHA, ECR image reference, task definition revision, task ARN,
and PASS line before removing the log group. Keep credentials out of the record.

### 6. Clean up the Session 15 stack and password

After the smoke task stops, delete the stack. CloudFormation removes the
cluster and log group and deregisters its task definition. The password was
created separately, so delete it separately. Keep the ECR image, repository,
execution role, and shared networking.

```powershell
aws cloudformation delete-stack --stack-name 'order-service-learning-session-15' `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Could not request stack deletion' }

aws cloudformation wait stack-delete-complete --stack-name 'order-service-learning-session-15' `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Check the stack Events tab before continuing' }

aws ssm delete-parameter --name '/order-service/learning/session-15/db-password' `
    --region $awsRegion --profile $awsProfile
if ($LASTEXITCODE -ne 0) { throw 'Could not delete the Session 15 password parameter' }

aws ssm describe-parameters `
    --parameter-filters 'Key=Name,Option=Equals,Values=/order-service/learning/session-15/db-password' `
    --region $awsRegion --profile $awsProfile `
    --query 'length(Parameters)' --output text
```

The final check should return `0`. Use `delete-parameter --name` for one
parameter. The bulk command `delete-parameters --names` requires its own IAM
action, `ssm:DeleteParameters`. The lab policy grants `ssm:DeleteParameter`
for the learning parameter path.



## Interview debrief

1. Why should a failing integration test block image publication?
2. Why build the Docker image from the same JAR that passed Maven?
3. How do a commit SHA tag, an image digest, and a task definition revision
   help you identify what ran?
4. What would your AWS smoke test verify before calling a release successful?

## References

- [GitHub Actions builds with Maven](https://docs.github.com/en/actions/tutorials/build-and-test-code/java-with-maven)
- [Pushing an image to Amazon ECR](https://docs.aws.amazon.com/AmazonECR/latest/userguide/image-push.html)
- [Amazon ECS task definitions](https://docs.aws.amazon.com/AmazonECS/latest/developerguide/task_definitions.html)
