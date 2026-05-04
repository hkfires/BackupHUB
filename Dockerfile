# syntax=docker/dockerfile:1

FROM golang:1.25-alpine AS build

ARG TARGETOS=linux
ARG TARGETARCH=amd64

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -trimpath -ldflags="-s -w" -o /out/backuphub ./cmd/backuphub

FROM alpine:3.22

RUN addgroup -S backuphub \
	&& adduser -S -G backuphub backuphub \
	&& apk add --no-cache ca-certificates

USER backuphub
WORKDIR /app

COPY --from=build /out/backuphub /usr/local/bin/backuphub

EXPOSE 39081

ENTRYPOINT ["backuphub"]
