#!/bin/bash
# Copyright 2026 Viacheslav Inozemtsev
# SPDX-License-Identifier: Apache-2.0
#
# The instance's first boot: Docker and Compose from Ubuntu's own archive, and the `ubuntu` user
# allowed to run them. `cloud-init status --wait` over SSH returns once this is done.
set -euxo pipefail
apt-get update
apt-get install -y docker.io docker-compose-v2
usermod -aG docker ubuntu
