# Docker prerequisites

Install Docker and start its daemon manually before `make init`. The host does not need Python or a JDK. Python/RabbitMQ images and Python dependencies are pinned in the repository; the host Docker version is recorded during validation.

## macOS

Download the appropriate Apple Silicon/Intel installer from [Docker Desktop for Mac](https://docs.docker.com/desktop/setup/install/mac-install/). From the directory containing `Docker.dmg`:

```sh
sudo hdiutil attach Docker.dmg
sudo /Volumes/Docker/Docker.app/Contents/MacOS/install
sudo hdiutil detach /Volumes/Docker
open -a Docker
```

Complete Docker Desktop's first-run setup, wait for the engine to become ready, and allow access to the checkout directory if prompted. In Settings → Resources, allocate the target environment of 2 CPUs and 4 GiB RAM before benchmarking quotas. If new containers remain in Created, inspect Docker Desktop before attributing the problem to the application.

## Ubuntu

On a fresh Ubuntu machine, including an Ubuntu guest in VirtualBox, install Docker Engine from the [Docker apt repository](https://docs.docker.com/engine/install/ubuntu/).

First, run this command on its own, enter your password if prompted, and wait for the shell prompt to return:

```sh
sudo -v
```

Then paste the entire block below, including both `DOCKER_SETUP` lines, and press Enter if needed. It saves the commands in a temporary script before executing them. This avoids losing later commands when `sudo` or a child process reads terminal input during a multiline paste.

```sh
docker_setup_script="$(mktemp)"
cat > "$docker_setup_script" <<'DOCKER_SETUP'
#!/usr/bin/env bash
set -euo pipefail

sudo apt-get update </dev/null
sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y ca-certificates curl </dev/null
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
sudo tee /etc/apt/sources.list.d/docker.sources <<EOF
Types: deb
URIs: https://download.docker.com/linux/ubuntu
Suites: $(. /etc/os-release && echo "${UBUNTU_CODENAME:-$VERSION_CODENAME}")
Components: stable
Architectures: $(dpkg --print-architecture)
Signed-By: /etc/apt/keyrings/docker.asc
EOF
sudo apt-get update </dev/null
sudo env DEBIAN_FRONTEND=noninteractive apt-get install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin </dev/null
sudo systemctl enable --now docker
sudo docker version </dev/null
sudo docker compose version </dev/null
sudo docker run --rm hello-world </dev/null
DOCKER_SETUP
bash "$docker_setup_script"
```

Wait for the script to finish. Messages such as `Unpacking curl`, `Setting up curl`, and `Processing triggers for man-db` are normal package-installation output. The script should continue through Docker installation and the `hello-world` container check. It stops at the first command that fails; resolve the displayed error before rerunning `bash "$docker_setup_script"` in the same terminal.

### Ubuntu user access

The installer checks above use `sudo`. They do not grant your regular Ubuntu account access to the Docker socket. Complete this step before running Make commands without `sudo`. The `docker` group grants root-level privileges; see the official [post-install instructions](https://docs.docker.com/engine/install/linux-postinstall/).

Add your current login user to the group:

```sh
sudo groupadd --force docker && sudo usermod -aG docker "$USER"
```

Run the next command separately, then wait for the new shell prompt:

```sh
newgrp docker
```

`newgrp` starts a child shell with Docker group access. Run the remaining checks and Make commands in that shell. Alternatively, fully log out of Ubuntu and log back in; opening another terminal in the same desktop session may retain the old groups.

```sh
id -nG
docker version
docker run --rm hello-world
```

The group list must include `docker`, `docker version` must show both Client and Server, and the test container must succeed without `sudo`. `docker compose version` alone only checks the CLI and does not prove daemon access. If you get `permission denied` for `/var/run/docker.sock`, fix user access before continuing; later Make targets will fail for the same reason.

Once these checks pass, return to the project root and run `make demo RUN_ID=demo-001`. It stops at the first failed stage. Use the same user and Compose project throughout the run.

## Windows

Use Linux containers in Docker Desktop and a WSL shell with `make`; do not run the worker directly in Windows Python. Follow [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/), launch the application, and complete first-run setup. In WSL Ubuntu, run `sudo apt update`, then `sudo apt install -y make`, and enable Docker Desktop WSL integration for that distribution. Follow the README commands from a checkout inside WSL. End-to-end operation on a Windows host has not been validated.

## Pre-run checks

```sh
docker version
docker compose version
docker buildx version
docker compose up --help
docker run --rm hello-world
```

Both Client and Server must be available, Compose must support `--wait`, and the test container must complete successfully. On Ubuntu, run these checks after completing user access above. Then return to the [README](../README.md#how-to-run).
