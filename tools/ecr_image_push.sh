#!/bin/bash
set -xe

# usage:
# 1. set your AWS credentials
# 2 ./ecr_image_push.sh "1.21.1-SNAPSHOT" "developer/site-coordinator" "1.21.1-dev"
BUILD_IMAGE_TAG=$1 # the tag for the image you want to push to ECR, use docker cli to get the value, e.g. "1.21.1-SNAPSHOT"
ECR_IMAGE_REPO=${2:-"developer/site-coordinator"} # the name of your ECR repo e.g. "my/ecr-repo"
ECR_IMAGE_TAG=${3:-"${BUILD_IMAGE_TAG}"} # the tag for the image you are pushing to ECR e.g. "1.21.1-dev"
AWS_ACCOUNT_ID=${4:-839396675571} # the aws account id where your ECR repo resides
BUILD_IMAGE_NAME=${5:-"sdartifact.td.teradata.com:7001/streams-service/streams-site-coordinator-service"} # the name of the image you want to push to ECR, use docker cli to get the value

# tag your image
docker tag ${BUILD_IMAGE_NAME}:${BUILD_IMAGE_TAG} ${AWS_ACCOUNT_ID}.dkr.ecr.us-west-2.amazonaws.com/${ECR_IMAGE_REPO}:${ECR_IMAGE_TAG}

# push to your ECR
docker push ${AWS_ACCOUNT_ID}.dkr.ecr.us-west-2.amazonaws.com/${ECR_IMAGE_REPO}:${ECR_IMAGE_TAG}
