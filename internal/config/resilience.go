package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"time"
)

func loadResilience(cfg *Config) error {
	var err error
	cfg.RetryAttempts, err = optionalInt("PUSH_RETRY_MAX_ATTEMPTS", 3)
	if err != nil {
		return err
	}
	cfg.BackoffInitial, err = optionalDuration("PUSH_BACKOFF_INITIAL", 100*time.Millisecond)
	if err != nil {
		return err
	}
	cfg.BackoffMax, err = optionalDuration("PUSH_BACKOFF_MAX", 2*time.Second)
	if err != nil {
		return err
	}
	cfg.BackoffMultiplier, err = boundedFloat("PUSH_BACKOFF_MULTIPLIER", 2, 1, math.MaxFloat64)
	if err != nil {
		return err
	}
	cfg.BackoffJitter, err = boundedFloat("PUSH_BACKOFF_JITTER", 0.2, 0, 1)
	if err != nil {
		return err
	}
	cfg.PushRate, err = boundedFloat("PUSH_RATE_LIMIT_RPS", 20, math.SmallestNonzeroFloat64, math.MaxFloat64)
	if err != nil {
		return err
	}
	cfg.PushBurst, err = optionalInt("PUSH_RATE_LIMIT_BURST", 40)
	if err != nil {
		return err
	}
	cfg.OutboxBatch, err = optionalInt("OUTBOX_BATCH_SIZE", 100)
	if err != nil {
		return err
	}
	cfg.OutboxPoll, err = optionalDuration("OUTBOX_POLL_INTERVAL", time.Second)
	if err != nil {
		return err
	}
	cfg.BreakerFailures, err = optionalInt("PUSH_BREAKER_FAILURES", 5)
	if err != nil {
		return err
	}
	cfg.BreakerSuccesses, err = optionalInt("PUSH_BREAKER_SUCCESSES", 2)
	if err != nil {
		return err
	}
	cfg.BreakerCooldown, err = optionalDuration("PUSH_BREAKER_COOLDOWN", 5*time.Second)
	return err
}

func boundedFloat(key string, fallback, lower, upper float64) (float64, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}
	number, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(number) || number < lower || number > upper {
		return 0, fmt.Errorf("%s must be a number in [%g, %g]", key, lower, upper)
	}
	return number, nil
}
