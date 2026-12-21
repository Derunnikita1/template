package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	BreakerFailures, BreakerSuccesses          int
	BreakerCooldown                            time.Duration
	RetryAttempts, PushBurst, OutboxBatch      int
	BackoffInitial, BackoffMax, OutboxPoll     time.Duration
	BackoffMultiplier, BackoffJitter, PushRate float64
	HTTPAddr                                   string
	HTTPReadTimeout                            time.Duration
	HTTPReadHeaderTimeout                      time.Duration
	HTTPWriteTimeout                           time.Duration
	HTTPIdleTimeout                            time.Duration
	LogLevel                                   slog.Level
	ShutdownTimeout                            time.Duration
	DatabaseURL                                string
	DatabaseMaxConns                           int32
	DatabaseMinConns                           int32
	DatabaseMaxConnLifetime                    time.Duration
	DatabaseConnectTimeout                     time.Duration
	DatabaseQueryTimeout                       time.Duration
	OTelServiceName                            string
	OTelExporterEndpoint                       string
	OTelExporterProtocol                       string
	OTelResourceAttributes                     string
	OTelTracesSampler                          string
	PositionCheckInterval                      time.Duration
	PositionStaleAfter                         time.Duration
	PositionWorkers                            int
	PositionQueueSize                          int
	PushGRPCAddr                               string
	GRPCAddr                                   string
	PositionStreamBuffer                       int
	BrokerBrokers                              []string
	BrokerTimeout                              time.Duration
	TripEventsTopic                            string
	TripCommandsTopic                          string
	TripCommandsDLQTopic                       string
	ConsumerGroup                              string
	PushRequestTimeout                         time.Duration
}

func Load() (Config, error) {
	loaders := []func(*Config) error{loadHTTP, loadDatabase, loadTelemetry, loadPositions, loadMessaging, loadResilience}
	var cfg Config
	for _, load := range loaders {
		if err := load(&cfg); err != nil {
			return Config{}, err
		}
	}
	return cfg, nil
}

func loadPositions(cfg *Config) error {
	var err error
	if cfg.PositionCheckInterval, err = optionalDuration("POSITION_CHECK_INTERVAL", 30*time.Second); err != nil {
		return err
	}
	if cfg.PositionStaleAfter, err = optionalDuration("POSITION_STALE_AFTER", 60*time.Second); err != nil {
		return err
	}
	if cfg.PositionWorkers, err = optionalInt("POSITION_WORKERS", 4); err != nil {
		return err
	}
	if cfg.PositionQueueSize, err = optionalInt("POSITION_QUEUE_SIZE", 100); err != nil {
		return err
	}
	if cfg.PushGRPCAddr, err = required("PUSH_GRPC_ADDR"); err != nil {
		return err
	}
	if cfg.PushRequestTimeout, err = optionalDuration("PUSH_REQUEST_TIMEOUT", time.Second); err != nil {
		return err
	}
	return nil
}

func loadHTTP(cfg *Config) error {
	var err error
	if cfg.HTTPAddr, err = required("HTTP_ADDR"); err != nil {
		return err
	}
	if cfg.HTTPReadTimeout, err = optionalDuration("HTTP_READ_TIMEOUT", 10*time.Second); err != nil {
		return err
	}
	if cfg.HTTPReadHeaderTimeout, err = optionalDuration("HTTP_READ_HEADER_TIMEOUT", 5*time.Second); err != nil {
		return err
	}
	if cfg.HTTPWriteTimeout, err = optionalDuration("HTTP_WRITE_TIMEOUT", 15*time.Second); err != nil {
		return err
	}
	if cfg.HTTPIdleTimeout, err = optionalDuration("HTTP_IDLE_TIMEOUT", 60*time.Second); err != nil {
		return err
	}
	if cfg.ShutdownTimeout, err = requiredDuration("SHUTDOWN_TIMEOUT"); err != nil {
		return err
	}
	level, err := required("LOG_LEVEL")
	if err != nil {
		return err
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(level)); err != nil {
		return fmt.Errorf("parse LOG_LEVEL: %w", err)
	}
	return nil
}

func loadDatabase(cfg *Config) error {
	var err error
	if cfg.DatabaseURL, err = required("DATABASE_URL"); err != nil {
		return err
	}
	if cfg.DatabaseMaxConns, err = requiredInt32("DATABASE_MAX_CONNS"); err != nil {
		return err
	}
	if cfg.DatabaseMinConns, err = requiredInt32("DATABASE_MIN_CONNS"); err != nil {
		return err
	}
	if cfg.DatabaseMaxConnLifetime, err = requiredDuration("DATABASE_MAX_CONN_LIFETIME"); err != nil {
		return err
	}
	if cfg.DatabaseConnectTimeout, err = requiredDuration("DATABASE_CONNECT_TIMEOUT"); err != nil {
		return err
	}
	if cfg.DatabaseQueryTimeout, err = requiredDuration("DATABASE_QUERY_TIMEOUT"); err != nil {
		return err
	}
	return nil
}

func loadTelemetry(cfg *Config) error {
	var err error
	if cfg.OTelServiceName, err = required("OTEL_SERVICE_NAME"); err != nil {
		return err
	}
	if cfg.OTelExporterEndpoint, err = required("OTEL_EXPORTER_OTLP_ENDPOINT"); err != nil {
		return err
	}
	if cfg.OTelExporterProtocol, err = required("OTEL_EXPORTER_OTLP_PROTOCOL"); err != nil {
		return err
	}
	if cfg.OTelExporterProtocol != "http/protobuf" {
		return fmt.Errorf("OTEL_EXPORTER_OTLP_PROTOCOL must be http/protobuf")
	}
	if cfg.OTelResourceAttributes, err = required("OTEL_RESOURCE_ATTRIBUTES"); err != nil {
		return err
	}
	if cfg.OTelTracesSampler, err = required("OTEL_TRACES_SAMPLER"); err != nil {
		return err
	}
	return nil
}

func required(name string) (string, error) {
	value := os.Getenv(name)
	if value == "" {
		return "", fmt.Errorf("required environment variable %s is not set", name)
	}
	return value, nil
}

func requiredDuration(name string) (time.Duration, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be greater than zero", name)
	}
	return duration, nil
}

func optionalDuration(name string, defaultValue time.Duration) (time.Duration, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultValue, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be greater than zero", name)
	}
	return duration, nil
}

func requiredInt32(name string) (int32, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	number, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if number <= 0 {
		return 0, fmt.Errorf("%s must be greater than zero", name)
	}
	return int32(number), nil
}

func optionalInt(name string, defaultValue int) (int, error) {
	value := os.Getenv(name)
	if value == "" {
		return defaultValue, nil
	}
	number, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("parse %s: %w", name, err)
	}
	if number <= 0 {
		return 0, fmt.Errorf("%s must be greater than zero", name)
	}
	return number, nil
}

func loadMessaging(cfg *Config) error {
	brokers, err := required("BROKER_BROKERS")
	if err != nil {
		return err
	}
	for broker := range strings.SplitSeq(brokers, ",") {
		broker = strings.TrimSpace(broker)
		if broker == "" {
			return fmt.Errorf("BROKER_BROKERS contains an empty address")
		}
		cfg.BrokerBrokers = append(cfg.BrokerBrokers, broker)
	}
	cfg.GRPCAddr = defaultEnv("GRPC_ADDR", ":9091")
	if cfg.PositionStreamBuffer, err = optionalInt("POSITION_STREAM_BUFFER", 32); err != nil {
		return err
	}
	cfg.TripEventsTopic = defaultEnv("TRIP_EVENTS_TOPIC", "trip.events.v1")
	cfg.TripCommandsTopic = defaultEnv("TRIP_COMMANDS_TOPIC", "trip.commands.v1")
	cfg.TripCommandsDLQTopic = defaultEnv("TRIP_COMMANDS_DLQ_TOPIC", "trip.commands.v1.dlq")
	cfg.ConsumerGroup = defaultEnv("CONSUMER_GROUP", "trip-service")
	cfg.BrokerTimeout, err = optionalDuration("BROKER_TIMEOUT", 3*time.Second)
	return err
}

func defaultEnv(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
