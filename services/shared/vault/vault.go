package vault

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Secrets holds the credential configuration retrieved from Vault
type Secrets struct {
	PostgresURL  string
	RedisURL     string
	KafkaBrokers string
}

type vaultResponse struct {
	Data struct {
		Data map[string]interface{} `json:"data"`
	} `json:"data"`
}

// LoadSecrets retrieves secret values from Vault
func LoadSecrets(vaultAddr string, tokenPath string) (*Secrets, error) {
	token := os.Getenv("VAULT_TOKEN")
	if token == "" {
		// Read token from file if environment variable not set
		tokenBytes, err := os.ReadFile(tokenPath)
		if err != nil {
			return nil, fmt.Errorf("failed to read vault token from %s: %w", tokenPath, err)
		}
		token = strings.TrimSpace(string(tokenBytes))
	}

	if token == "" {
		return nil, fmt.Errorf("vault token is empty")
	}

	url := fmt.Sprintf("%s/v1/secret/data/go-micro-stack", vaultAddr)
	client := &http.Client{Timeout: 5 * time.Second}

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create vault request: %w", err)
	}

	req.Header.Set("X-Vault-Token", token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("vault request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		bodyBytes, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("vault returned status %d: %s", resp.StatusCode, string(bodyBytes))
	}

	var vaultResp vaultResponse
	if err := json.NewDecoder(resp.Body).Decode(&vaultResp); err != nil {
		return nil, fmt.Errorf("failed to decode vault response: %w", err)
	}

	data := vaultResp.Data.Data
	postgresURL, _ := data["postgres_url"].(string)
	redisURL, _ := data["redis_url"].(string)
	kafkaBrokers, _ := data["kafka_brokers"].(string)

	if postgresURL == "" || redisURL == "" || kafkaBrokers == "" {
		return nil, fmt.Errorf("missing one or more required secrets from vault: %+v", data)
	}

	return &Secrets{
		PostgresURL:  postgresURL,
		RedisURL:     redisURL,
		KafkaBrokers: kafkaBrokers,
	}, nil
}
