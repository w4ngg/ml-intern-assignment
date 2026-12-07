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

If your account cannot access the daemon, run Docker checks and Make commands with `sudo` or configure Docker permissions using the official [post-install instructions](https://docs.docker.com/engine/install/linux-postinstall/). Use the same user and Compose project for the entire command sequence.

## Windows

Use Linux containers in Docker Desktop and a WSL shell with `make`; do not run the worker directly in Windows Python. Follow [Docker Desktop for Windows](https://docs.docker.com/desktop/setup/install/windows-install/), launch the application, and complete first-run setup. In WSL Ubuntu, run `sudo apt update`, then `sudo apt install -y make`, and enable Docker Desktop WSL integration for that distribution. Follow the README commands from a checkout inside WSL. End-to-end operation on a Windows host has not been validated.

## Pre-run checks

```sh
docker version
docker compose version
docker compose up --help
```

Both Client and Server must be available, and Compose must support `--wait`. Then return to the [README](../README.md#how-to-run).
