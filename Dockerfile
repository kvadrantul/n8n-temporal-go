ARG GO_VERSION=1.25

FROM golang:${GO_VERSION}-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -o /app ./cmd

FROM alpine:3.20
COPY --from=builder /app /app
COPY testdata/ /data/
ENTRYPOINT ["/app"]
CMD ["worker"]
