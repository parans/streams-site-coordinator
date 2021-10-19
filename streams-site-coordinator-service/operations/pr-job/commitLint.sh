#!/bin/bash
# set -x
# checks for existance of at least one JIRA number and commit style requirements
# on the first commit of feature branch
ORG=${1:-vantage-streams} # GitHub Org, e.g. vantage-streams
REPO=${2:-streams-site-coordinator} # Git Repo, e.g. my-repo
STABLE_BRANCH=${3:-develop} #e.g. develop

baseRemote=$(echo $(git remote -v | grep $ORG/$REPO | grep fetch | awk '{print $1;}') | awk '{print $1;}')
sha=$(git log $baseRemote/$STABLE_BRANCH.. --format=format:%H | tail -1)

if [[ $sha != '' ]]; then
  commitMessage=$(git log --format=%B -n 1 $sha)
  # check commit lint
  ./.githooks/commit-msg "$commitMessage"
else
  echo no commits to lint
fi
