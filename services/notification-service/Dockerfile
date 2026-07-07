# Build stage
FROM golang:alpine AS builder
WORKDIR /app
COPY services/shared/ services/shared/
COPY services/notification-service/ services/notification-service/
WORKDIR /app/services/notification-service
RUN go build -o notification-service main.go

# Run stage
FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/services/notification-service/notification-service .
CMD ["./notification-service"]
