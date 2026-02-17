# Build stage
FROM golang:1.22-alpine AS builder
WORKDIR /app
COPY go.mod .
RUN go mod tidy
COPY . .
RUN CGO_ENABLED=0 go build -o /spool ./cmd/spool

# Run stage
FROM alpine:3.19
RUN apk --no-cache add ca-certificates
COPY --from=builder /spool /spool
COPY --from=builder /app/configs /app/configs
WORKDIR /app
EXPOSE 8080
ENTRYPOINT ["/spool"]
