package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"distdb/internal/cluster"
)

type Config struct {
	NodeID          string
	Role            string
	Port            string
	BindAddress     string
	NodeURL         string
	MySQLDSN        string
	TLSEnabled      bool
	TLSCertFile     string
	TLSKeyFile      string
	ReplicationKey  string
	HeartbeatMillis int
	WorkerCount     int
	Peers           []cluster.Peer
	BonusWorkers    []cluster.BonusWorker
}

func Load(defaultRole string) (Config, error) {
	cfg := Config{
		NodeID:          getEnv("NODE_ID", "node-1"),
		Role:            getEnv("NODE_ROLE", defaultRole),
		Port:            getEnv("PORT", "8080"),
		BindAddress:     getEnv("BIND_ADDRESS", "0.0.0.0"),
		NodeURL:         normalizeURL(getEnv("NODE_URL", "")),
		MySQLDSN:        getEnv("MYSQL_DSN", "root:root@tcp(127.0.0.1:3306)/mysql?parseTime=true&multiStatements=true"),
		TLSEnabled:      getEnvBool("TLS_ENABLED", false),
		TLSCertFile:     getEnv("TLS_CERT_FILE", ""),
		TLSKeyFile:      getEnv("TLS_KEY_FILE", ""),
		ReplicationKey:  getEnv("REPLICATION_SECRET", "distdb-secret"),
		HeartbeatMillis: getEnvInt("HEARTBEAT_MS", 3000),
		WorkerCount:     getEnvInt("WORKER_COUNT", 4),
	}

	if cfg.NodeURL == "" && cfg.BindAddress != "" && cfg.BindAddress != "0.0.0.0" {
		cfg.NodeURL = normalizeURL(fmt.Sprintf("%s:%s", cfg.BindAddress, cfg.Port))
	}

	peers, err := parsePeers(os.Getenv("CLUSTER_PEERS"))
	if err != nil {
		return Config{}, err
	}
	cfg.Peers = peers

	bonusWorkers, err := parseBonusWorkers(os.Getenv("BONUS_WORKERS"))
	if err != nil {
		return Config{}, err
	}
	cfg.BonusWorkers = bonusWorkers
	return cfg, nil
}

func parsePeers(raw string) ([]cluster.Peer, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}

	parts := strings.Split(raw, ";")
	peers := make([]cluster.Peer, 0, len(parts))
	for _, item := range parts {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		chunks := strings.Split(item, "|")
		if len(chunks) != 4 {
			return nil, fmt.Errorf("invalid peer definition: %s", item)
		}
		priority, err := strconv.Atoi(chunks[3])
		if err != nil {
			return nil, fmt.Errorf("invalid peer priority in %s: %w", item, err)
		}
		peers = append(peers, cluster.Peer{
			ID:       chunks[0],
			URL:      strings.TrimRight(chunks[1], "/"),
			Role:     chunks[2],
			Priority: priority,
		})
	}
	return peers, nil
}

func parseBonusWorkers(raw string) ([]cluster.BonusWorker, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}

	parts := strings.Split(raw, ";")
	workers := make([]cluster.BonusWorker, 0, len(parts))
	for _, item := range parts {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		chunks := strings.Split(item, "|")
		if len(chunks) != 3 {
			return nil, fmt.Errorf("invalid bonus worker definition: %s", item)
		}
		workers = append(workers, cluster.BonusWorker{
			ID:   chunks[0],
			URL:  strings.TrimRight(chunks[1], "/"),
			Kind: chunks[2],
		})
	}
	return workers, nil
}

func getEnv(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func getEnvInt(key string, fallback int) int {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvBool(key string, fallback bool) bool {
	value := strings.TrimSpace(strings.ToLower(os.Getenv(key)))
	switch value {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	case "":
		return fallback
	default:
		return fallback
	}
}

func normalizeURL(raw string) string {
	candidate := strings.TrimSpace(raw)
	if candidate == "" {
		return ""
	}
	candidate = strings.TrimRight(candidate, "/")
	if strings.HasPrefix(candidate, "http://") || strings.HasPrefix(candidate, "https://") {
		return candidate
	}
	return "http://" + candidate
}
