#!/bin/bash

set -euo pipefail

: "${VERSION:?Missing release version}"

#
# Prepare GPG Key is expected to be in base64
# Exported with gpg -a --export-secret-keys "your@email" | base64 > gpg.base64
#
printf '%s' "$GPG_KEY_BASE64" | base64 --decode | gpg --batch --yes --import
gpg -k

#
# Stage on Maven Central
#
echo "Staging $VERSION to Central Portal"

./mvnw \
    -s settings.xml \
    -Pcentral \
    -Dmaven.test.skip=true \
    clean deploy -B -D skipITs
