package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
	sharedkafka "go-micro-stack/shared/kafka"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

type CreateOrderRequest struct {
	CustomerID  string  `json:"customer_id"`
	TotalAmount float64 `json:"total_amount"`
}

type Order struct {
	ID          string    `json:"id"`
	CustomerID  string    `json:"customer_id"`
	Status      string    `json:"status"`
	TotalAmount float64   `json:"total_amount"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type OrderHandler struct {
	db            *sql.DB
	redisClient   *redis.Client
	kafkaProducer *sharedkafka.Producer
	tracer        trace.Tracer
}

func NewOrderHandler(db *sql.DB, redisClient *redis.Client, kafkaProducer *sharedkafka.Producer) *OrderHandler {
	return &OrderHandler{
		db:            db,
		redisClient:   redisClient,
		kafkaProducer: kafkaProducer,
		tracer:        otel.GetTracerProvider().Tracer("order-service-handler"),
	}
}

func (h *OrderHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}

	h.CreateOrder(w, r)
}

func (h *OrderHandler) CreateOrder(w http.ResponseWriter, r *http.Request) {
	// Extract parent trace context from incoming HTTP headers (KrakenD API Gateway proxy)
	prop := otel.GetTextMapPropagator()
	ctx := prop.Extract(r.Context(), propagation.HeaderCarrier(r.Header))

	ctx, span := h.tracer.Start(ctx, "CreateOrder", trace.WithSpanKind(trace.SpanKindServer))
	defer span.End()

	// Validate Idempotency Key
	idemKey := r.Header.Get("X-Idempotency-Key")
	if idemKey == "" {
		h.writeError(w, http.StatusBadRequest, "X-Idempotency-Key header is required", span)
		return
	}
	span.SetAttributes(attribute.String("idempotency_key", idemKey))

	// Check Redis for Idempotency
	redisKey := fmt.Sprintf("idempotency:%s", idemKey)
	val, err := h.redisClient.Get(ctx, redisKey).Result()
	if err == nil {
		// Idempotency key exists
		if val == "IN_PROGRESS" {
			h.writeError(w, http.StatusConflict, "Request already in progress", span)
			return
		}
		// Request already completed, return cached response
		var cachedResp struct {
			Code int    `json:"code"`
			Body string `json:"body"`
		}
		if err := json.Unmarshal([]byte(val), &cachedResp); err == nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(cachedResp.Code)
			w.Write([]byte(cachedResp.Body))
			span.AddEvent("Returned cached idempotent response")
			return
		}
	} else if !errors.Is(err, redis.Nil) {
		h.writeError(w, http.StatusInternalServerError, fmt.Sprintf("Redis error: %v", err), span)
		return
	}

	// Acquire lock by setting key status to IN_PROGRESS
	// Set expiration of 1 hour to prevent lock lingering indefinitely in case of crash
	err = h.redisClient.Set(ctx, redisKey, "IN_PROGRESS", 1*time.Hour).Err()
	if err != nil {
		h.writeError(w, http.StatusInternalServerError, "Failed to acquire lock", span)
		return
	}

	// Parse JSON Body
	var req CreateOrderRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		h.releaseLock(ctx, redisKey)
		h.writeError(w, http.StatusBadRequest, "Invalid JSON body", span)
		return
	}

	if req.CustomerID == "" || req.TotalAmount <= 0 {
		h.releaseLock(ctx, redisKey)
		h.writeError(w, http.StatusBadRequest, "customer_id must be set and total_amount must be greater than zero", span)
		return
	}

	span.SetAttributes(
		attribute.String("customer_id", req.CustomerID),
		attribute.Float64("total_amount", req.TotalAmount),
	)

	// Database Write
	var order Order
	query := `
		INSERT INTO orders (customer_id, status, total_amount)
		VALUES ($1, $2, $3)
		RETURNING id, customer_id, status, total_amount, created_at, updated_at
	`
	err = h.db.QueryRowContext(ctx, query, req.CustomerID, "PENDING", req.TotalAmount).Scan(
		&order.ID, &order.CustomerID, &order.Status, &order.TotalAmount, &order.CreatedAt, &order.UpdatedAt,
	)
	if err != nil {
		h.releaseLock(ctx, redisKey)
		h.writeError(w, http.StatusInternalServerError, fmt.Sprintf("Database write error: %v", err), span)
		return
	}

	span.SetAttributes(attribute.String("order_id", order.ID))
	span.AddEvent("Order written to Postgres")

	// Publish Event to Kafka
	orderEventBytes, err := json.Marshal(order)
	if err != nil {
		h.releaseLock(ctx, redisKey)
		h.writeError(w, http.StatusInternalServerError, "Failed to serialize Kafka event", span)
		return
	}

	err = h.kafkaProducer.Publish(ctx, "order-events", []byte(order.ID), orderEventBytes)
	if err != nil {
		// Log error but keep processing (or roll back DB. Since it is pending, in production we would retry or use Outbox Pattern)
		span.RecordError(err)
		span.AddEvent("Kafka publish failed")
		// We proceed but set order status failed in response or DB later. For MVP we'll treat it as critical
		h.releaseLock(ctx, redisKey)
		h.writeError(w, http.StatusInternalServerError, fmt.Sprintf("Kafka publish error: %v", err), span)
		return
	}
	span.AddEvent("Event published to Kafka")

	// Prepare Success Response
	respBytes, err := json.Marshal(order)
	if err != nil {
		h.releaseLock(ctx, redisKey)
		w.WriteHeader(http.StatusCreated)
		return
	}

	// Cache Response in Redis
	cachedVal := struct {
		Code int    `json:"code"`
		Body string `json:"body"`
	}{
		Code: http.StatusCreated,
		Body: string(respBytes),
	}
	cachedValBytes, _ := json.Marshal(cachedVal)
	// Cache response for 24 hours
	h.redisClient.Set(ctx, redisKey, string(cachedValBytes), 24*time.Hour)

	// Save idempotency key response inside Postgres (Audit Logs)
	auditQuery := `
		INSERT INTO idempotency_keys (key, response_code, response_body)
		VALUES ($1, $2, $3)
		ON CONFLICT (key) DO NOTHING
	`
	_, _ = h.db.ExecContext(ctx, auditQuery, idemKey, http.StatusCreated, string(respBytes))

	// Return response to Client
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	w.Write(respBytes)
}

func (h *OrderHandler) releaseLock(ctx context.Context, redisKey string) {
	h.redisClient.Del(ctx, redisKey)
}

func (h *OrderHandler) writeError(w http.ResponseWriter, code int, msg string, span trace.Span) {
	span.RecordError(errors.New(msg))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"error": map[string]string{
			"code":    http.StatusText(code),
			"message": msg,
		},
	})
}
