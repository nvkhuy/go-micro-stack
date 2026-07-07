package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
	sharedkafka "go-micro-stack/shared/kafka"
	sharedotel "go-micro-stack/shared/otel"
	sharedvault "go-micro-stack/shared/vault"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type Order struct {
	ID          string    `json:"id"`
	CustomerID  string    `json:"customer_id"`
	Status      string    `json:"status"`
	TotalAmount float64   `json:"total_amount"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

func main() {
	log.Println("Starting Notification Service...")

	// 1. Load config paths
	vaultAddr := os.Getenv("VAULT_ADDR")
	if vaultAddr == "" {
		vaultAddr = "http://vault:8200"
	}
	tokenPath := os.Getenv("VAULT_TOKEN_PATH")
	if tokenPath == "" {
		tokenPath = "/vault/token/.vault-token"
	}
	if _, err := os.Stat(tokenPath); err != nil {
		tokenPath = "./.vault-token"
	}

	otelCollectorAddr := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelCollectorAddr == "" {
		otelCollectorAddr = "otel-collector:4317"
	}

	// 2. Fetch Kafka brokers from Vault with retry
	var secrets *sharedvault.Secrets
	var err error
	for i := 0; i < 15; i++ {
		log.Printf("Connecting to Vault at %s (attempt %d/15)...", vaultAddr, i+1)
		secrets, err = sharedvault.LoadSecrets(vaultAddr, tokenPath)
		if err == nil {
			break
		}
		log.Printf("Vault connection failed: %v. Retrying in 3 seconds...", err)
		time.Sleep(3 * time.Second)
	}
	if err != nil {
		log.Fatalf("Fatal: failed to load secrets from Vault: %v", err)
	}
	log.Println("Successfully retrieved secrets from Vault.")

	// 3. Initialize OpenTelemetry
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	otelShutdown, err := sharedotel.InitTelemetry(ctx, "notification-service", otelCollectorAddr)
	if err != nil {
		log.Fatalf("Failed to initialize OpenTelemetry: %v", err)
	}
	defer func() {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutCancel()
		if err := otelShutdown(shutCtx); err != nil {
			log.Printf("Error shutting down OTEL: %v", err)
		}
	}()

	tracer := otel.GetTracerProvider().Tracer("notification-service")

	// 4. Initialize Kafka Consumer with retry
	log.Printf("Connecting to Kafka brokers at %s...", secrets.KafkaBrokers)
	kafkaBrokers := []string{secrets.KafkaBrokers}
	
	// Create Kafka Topic if not exists by reading metadata
	for i := 0; i < 10; i++ {
		conn, err := kafka.Dial("tcp", secrets.KafkaBrokers)
		if err == nil {
			conn.Close()
			break
		}
		log.Printf("Kafka not ready: %v. Retrying in 3 seconds...", err)
		time.Sleep(3 * time.Second)
	}

	consumer := sharedkafka.NewConsumer(kafkaBrokers, "order-events", "notification-group")
	defer consumer.Close()
	log.Println("Kafka consumer connected.")

	// 5. Handle terminate signals for clean exit
	go func() {
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
		<-stop
		log.Println("Termination signal received. Shutting down consumer...")
		cancel()
	}()

	// 6. Start Subscription loop
	log.Println("Listening for order events...")
	err = consumer.Subscribe(ctx, func(msgCtx context.Context, msg kafka.Message) error {
		// Parse order event
		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			return fmt.Errorf("failed to unmarshal order event: %w", err)
		}

		// Continue trace span from context extracted by custom carrier
		msgCtx, span := tracer.Start(msgCtx, "SendNotification", trace.WithSpanKind(trace.SpanKindConsumer))
		defer span.End()

		span.SetAttributes(
			attribute.String("order_id", order.ID),
			attribute.String("customer_id", order.CustomerID),
			attribute.Float64("total_amount", order.TotalAmount),
		)

		// Simulate processing delay
		time.Sleep(200 * time.Millisecond)

		// Structured JSON stdout log that includes trace_id for Promtail log ingestion
		traceID := span.SpanContext().TraceID().String()
		spanID := span.SpanContext().SpanID().String()

		logLine := map[string]interface{}{
			"level":        "info",
			"ts":           time.Now().Format(time.RFC3339),
			"logger":       "notification-service",
			"msg":          fmt.Sprintf("Notification dispatched for order %s to customer %s", order.ID, order.CustomerID),
			"trace_id":     traceID,
			"span_id":      spanID,
			"order_id":     order.ID,
			"total_amount": order.TotalAmount,
		}

		logBytes, _ := json.Marshal(logLine)
		fmt.Println(string(logBytes))

		span.AddEvent("Notification dispatched")
		return nil
	})

	if err != nil {
		log.Fatalf("Error in consumer subscription loop: %v", err)
	}

	log.Println("Notification Service exited cleanly.")
}
