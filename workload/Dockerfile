# Global Retry Budget Benchmark
# File: Dockerfile
# Description: Builds the load generator image (k6 1.3.0 with a small wrapper).
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

FROM grafana/k6:1.3.0@sha256:3ddc8b1a33a2c3d8edc6e99b6a762ae36cba08788463458f5e6a7703e14eb77d

USER root
RUN mv /usr/bin/k6 /usr/bin/k6-real
COPY --chmod=755 k6 /usr/bin/k6
USER 12345
WORKDIR /results
