# GitLab CI/CD

[中文](../../devops/gitlab-ci-cd.md)

## Pipeline

| Stage | Work | Output |
|---|---|---|
| Build | Compile Release and install services | Release and test artifacts |
| Test | Run registered CTest cases and informational source checks | Test reports |
| Image | Build and publish a runtime image | Commit-tagged image, with additional default-branch or version tags |
| Deploy | Manually trigger production Compose deployment over SSH | GitLab environment deployment record |

## Delivery

Branch and tag pipelines build and test the project. The image stage publishes to GitLab Container Registry. The default branch also publishes latest, and version tags publish matching image tags.

## Environment

The deployment host requires Docker Compose, registry access, configuration, persistent storage and network connectivity. Manage SSH and registry credentials through protected CI variables.

[Deployment guide](../deployment/deployment.md)

