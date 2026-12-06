# Global Retry Budget Benchmark
# File: Dockerfile
# Description: Builds the retry-budget coordinator image.
#
# Author: Victor Månsson
# Date: 14th September 2026
# License: Apache License 2.0 (see LICENSE)

FROM golang:1.23.0-alpine@sha256:d0b31558e6b3e4cc59f6011d79905835108c919143ebecc58f35965bf79948f4 AS builder
WORKDIR /src
COPY rb-coordinator/ .
RUN CGO_ENABLED=0 GOOS=linux go build -o /rb-coordinator .

FROM scratch
COPY --from=builder /rb-coordinator /rb-coordinator
EXPOSE 8080
ENTRYPOINT ["/rb-coordinator"]
