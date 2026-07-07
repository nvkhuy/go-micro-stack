package kafka
import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)
// KafkaHeaderCarrier implements propagation.TextMapCarrier for segmentio/kafka-go headers
type KafkaHeaderCarrier []kafka.Header

var _ propagation.TextMapCarrier = (*KafkaHeaderCarrier)(nil)

// Get retrieves a header value by key
func (c *KafkaHeaderCarrier) Get(key string) string {
	for _, h := range *c {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

// Set stores a header key-value pair
func (c *KafkaHeaderCarrier) Set(key string, value string) {
	// Remove existing key if any
	for i, h := range *c {
		if strings.EqualFold(h.Key, key) {
			(*c)[i].Value = []byte(value)
			return
		}
	}
	*c = append(*c, kafka.Header{
		Key:   key,
		Value: []byte(value),
	})
}

// Keys returns all header keys
func (c *KafkaHeaderCarrier) Keys() []string {
	keys := make([]string, len(*c))
	for i, h := range *c {
		keys[i] = h.Key
	}
	return keys
}

// Producer wraps kafka.Writer to publish events with trace propagation
type Producer struct {
	writer *kafka.Writer
}

// NewProducer instantiates a new producer
func NewProducer(brokers []string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Balancer: &kafka.LeastBytes{},
		},
	}
}

// Close shuts down the producer writer connection
func (p *Producer) Close() error {
	return p.writer.Close()
}

// Publish writes a message to Kafka, injecting the current OTEL trace context
func (p *Producer) Publish(ctx context.Context, topic string, key []byte, value []byte) error {
	var headers []kafka.Header
	carrier := KafkaHeaderCarrier(headers)
	
	// Inject current tracing context into headers
	otel.GetTextMapPropagator().Inject(ctx, &carrier)

	err := p.writer.WriteMessages(ctx, kafka.Message{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: []kafka.Header(carrier),
	})
	if err != nil {
		return fmt.Errorf("failed to write kafka message: %w", err)
	}

	return nil
}

// Consumer wraps kafka.Reader to subscribe to events and extract trace propagation
type Consumer struct {
	reader *kafka.Reader
}

// NewConsumer instantiates a new consumer for a group
func NewConsumer(brokers []string, topic string, groupID string) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:        brokers,
			Topic:          topic,
			GroupID:        groupID,
			MinBytes:       1,
			MaxBytes:       10e6, // 10MB
			CommitInterval: 1 * time.Second,
		}),
	}
}
// Close closes the consumer connection
func (c *Consumer) Close() error {
	return c.reader.Close()
}

// Subscribe listens for messages in a loop and processes them, extracting tracing context
func (c *Consumer) Subscribe(ctx context.Context, handler func(ctx context.Context, msg kafka.Message) error) error {
	for {
		// ReadMessage blocks until a message is available
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			// If context is done, stop the loop cleanly
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("failed to read kafka message: %w", err)
		}

		// Extract trace context from message headers
		carrier := KafkaHeaderCarrier(msg.Headers)
		msgCtx := otel.GetTextMapPropagator().Extract(ctx, &carrier)

		// Execute handler under extracted context
		if err := handler(msgCtx, msg); err != nil {
			// In production, you would publish to a Dead Letter Queue (DLQ) or retry
			fmt.Printf("Error processing message from topic %s offset %d: %v\n", msg.Topic, msg.Offset, err)
		}
	}
}
