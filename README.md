# flatcar-pauser

flatcar-pauser monitors the [flatcar linux](https://www.flatcar.org/docs/latest) version in Kubernetes clusters and uses a depends-on regime to make sure ci 
and dev environments are upgraded before production cluster is allowed to upgrade.

It uses the [Kubernetes Cluster API](https://cluster-api.sigs.k8s.io/) and [Apache Kafka](https://kafka.apache.org/documentation/) 
to monitor the clusters and [flatcar-linux-update-operator](https://github.com/flatcar/flatcar-linux-update-operator) annotations to control the rollout.


## Developer documentation

flatcar-pauser is written in [golang](https://go.dev/) and user go modules for dependency management.

The github workflow builds a docker image and publishes it til Google Artifact Registry

It is deployed as a Kubernetes application with [helm](https://helm.sh/) charts.

[docker-compose.yaml](docker-compose.yaml) can be used to run kafka locally and docker build/run to run it provided you have access to a local cluster.

### Prerequisites

* [golang](https://golang.org/doc/install)
* [docker](https://docs.docker.com/get-docker/)
* [kubectl](https://kubernetes.io/docs/tasks/tools/)
* [helm](https://helm.sh/docs/intro/install/)
* [k3d](https://k3d.io/#installation)
* [k3s](https://k3s.io/) (optional)
* [kafka](https://kafka.apache.org/quickstart) (optional)
* [flatcar-linux-update-operator](https://github.com/flatcar/flatcar-linux-update-operator)