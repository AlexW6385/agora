# One image with every binary; each Deployment or Compose service picks one
# with its command.
FROM golang:1.23-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN set -e; for s in gateway markets stats ingest; do \
      CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/$s ./services/$s/cmd; \
    done; \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/exchange ./services/exchange/cmd/exchange; \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/reconciler ./services/exchange/cmd/reconciler

FROM alpine:3.20
RUN adduser -D app
USER app
COPY --from=build /out/ /usr/local/bin/
