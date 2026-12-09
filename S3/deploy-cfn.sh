#!/bin/bash
echo "Deploying CloudFormation stack"

set -euo pipefail

awslocal cloudformation deploy \
  --stack-name cfn-quickstart-stack \
  --template-file /opt/code/localstack/cfn-quickstart-stack.yaml
