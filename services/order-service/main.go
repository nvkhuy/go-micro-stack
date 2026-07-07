package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	_ "github.com/lib/pq"
	
	"go-micro-stack/order-service/handler"
	sharedkafka "go-micro-stack/shared/kafka"
	sharedotel "go-micro-stack/shared/otel"
	sharedvault "go-micro-stack/shared/vault"
)

func main() {
	log.Println("Starting Order Service...")

	// 1. Load configuration paths
	vaultAddr := os.Getenv("VAULT_ADDR")
	if vaultAddr == "" {
		vaultAddr = "http://vault:8200" // Connect within docker network
	}
	tokenPath := os.Getenv("VAULT_TOKEN_PATH")
	if tokenPath == "" {
		tokenPath = "/vault/token/.vault-token" // Standard container path or local
	}
	if _, err := os.Stat(tokenPath); err != nil {
		// Fallback to local workspace token path for local debug
		tokenPath = "./.vault-token"
	}

	otelCollectorAddr := os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
	if otelCollectorAddr == "" {
		otelCollectorAddr = "otel-collector:4317"
	}

	// 2. Fetch Secrets from Vault with retry loop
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

	otelShutdown, err := sharedotel.InitTelemetry(ctx, "order-service", otelCollectorAddr)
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

	// 4. Connect to Postgres with retry
	log.Println("Connecting to Postgres...")
	db, err := sql.Open("postgres", secrets.PostgresURL)
	if err != nil {
		log.Fatalf("Failed to open Postgres connection: %v", err)
	}
	defer db.Close()

	// Wait for db health
	for i := 0; i < 10; i++ {
		err = db.Ping()
		if err == nil {
			break
		}
		log.Printf("Postgres not ready: %v. Retrying in 2 seconds...", err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("Fatal: failed to connect to Postgres: %v", err)
	}
	log.Println("Postgres connection established.")

	// Run Database Schema Migration
	schemaFile := "./db/schema.sql"
	schemaBytes, err := os.ReadFile(schemaFile)
	if err != nil {
		log.Printf("Warning: schema file %s not found. Skipping migration: %v", schemaFile, err)
	} else {
		log.Println("Running schema migrations...")
		_, err = db.Exec(string(schemaBytes))
		if err != nil {
			log.Fatalf("Database migration failed: %v", err)
		}
		log.Println("Schema migrations executed successfully.")
	}

	// 5. Connect to Redis with retry
	log.Printf("Connecting to Redis at %s...", secrets.RedisURL)
	redisOpt, err := redis.ParseURL("redis://" + secrets.RedisURL)
	var redisClient *redis.Client
	if err == nil {
		redisClient = redis.NewClient(redisOpt)
	} else {
		// Fallback to simple address
		redisClient = redis.NewClient(&redis.Options{
			Addr: secrets.RedisURL,
		})
	}
	defer redisClient.Close()

	for i := 0; i < 10; i++ {
		err = redisClient.Ping(ctx).Err()
		if err == nil {
			break
		}
		log.Printf("Redis not ready: %v. Retrying in 2 seconds...", err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		log.Fatalf("Fatal: failed to connect to Redis: %v", err)
	}
	log.Println("Redis connection established.")

	// 6. Connect to Kafka
	log.Printf("Connecting to Kafka brokers at %s...", secrets.KafkaBrokers)
	kafkaBrokers := []string{secrets.KafkaBrokers}
	kafkaProducer := sharedkafka.NewProducer(kafkaBrokers)
	defer kafkaProducer.Close()
	log.Println("Kafka producer initialized.")

	// 7. Initialize HTTP Route Handlers
	orderHandler := handler.NewOrderHandler(db, redisClient, kafkaProducer)
	
	mux := http.NewServeMux()
	mux.Handle("/orders", orderHandler)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("HEALTHY"))
	})

	server := &http.Server{
		Addr:    ":8081",
		Handler: mux,
	}

	// 8. Server execution & graceful shutdown listener
	go func() {
		log.Printf("HTTP server listening on %s", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server failed: %v", err)
		}
	}()

	// Wait for terminate signals
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop

	log.Println("Shutdown signal received. Shutting down gracefully...")

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutCancel()

	if err := server.Shutdown(shutCtx); err != nil {
		log.Printf("Server forced to shutdown: %v", err)
	}

	log.Println("Order Service exited cleanly.")
}
