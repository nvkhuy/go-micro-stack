# Build stage
FROM golang:alpine AS builder
WORKDIR /app
COPY services/shared/ services/shared/
COPY services/order-service/ services/order-service/
WORKDIR /app/services/order-service
RUN go build -o order-service main.go

# Run stage
FROM alpine:latest
RUN apk --no-cache add curl
WORKDIR /app
COPY --from=builder /app/services/order-service/order-service .
COPY services/order-service/db/schema.sql db/schema.sql
EXPOSE 8081
CMD ["./order-service"]
