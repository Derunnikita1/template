package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

const maxPollRecords = 8

type recordHandler interface {
	Handle(ctx context.Context, record *kgo.Record) error
}

type lagMetrics interface {
	Lag(ctx context.Context, lag int64)
}

type Consumer struct {
	client       *kgo.Client
	handler      recordHandler
	metrics      lagMetrics
	topic, group string
	timeout      time.Duration
	log          *slog.Logger
}

func NewConsumer(brokers []string, topic, group string, timeout time.Duration, handler recordHandler, metrics lagMetrics, log *slog.Logger) (*Consumer, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(topic), kgo.ConsumerGroup(group),
		kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	return &Consumer{client: client, handler: handler, metrics: metrics, topic: topic, group: group, timeout: timeout, log: log}, nil
}

// Run stops fetching on cancellation and completes a record already in progress.
func (c *Consumer) Run(ctx, workCtx context.Context) {
	defer c.client.CloseAllowingRebalance()
	ctx, cancel := context.WithCancel(ctx)
	var lag sync.WaitGroup
	lag.Go(func() { c.recordLag(ctx) })
	defer func() {
		cancel()
		lag.Wait()
	}()
	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, maxPollRecords)
		if fetches.IsClientClosed() {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if ctx.Err() == nil {
				c.log.WarnContext(ctx, "Kafka fetch failed", "topic", topic, "partition", partition, "err", err)
			}
		})
		c.processBatch(ctx, workCtx, fetches)
		c.client.AllowRebalance()
	}
}

type partitionResult struct {
	first, committed, next *kgo.Record
}

func (c *Consumer) processBatch(ctx, workCtx context.Context, fetches kgo.Fetches) {
	results := make(chan partitionResult, maxPollRecords)
	byPartition := make(map[int32][]*kgo.Record)
	fetches.EachRecord(func(record *kgo.Record) {
		byPartition[record.Partition] = append(byPartition[record.Partition], record)
	})
	var workers sync.WaitGroup
	for _, records := range byPartition {
		workers.Go(func() { results <- c.processPartition(ctx, workCtx, records) })
	}
	workers.Wait()
	close(results)

	commits := make([]*kgo.Record, 0, len(results))
	partitions := make([]partitionResult, 0, len(results))
	for result := range results {
		partitions = append(partitions, result)
		if result.committed != nil {
			commits = append(commits, result.committed)
		}
	}
	err := c.commit(workCtx, commits)
	if err != nil {
		c.log.ErrorContext(ctx, "commit Kafka offsets failed", "err", err)
	}
	// A partition may only advance through a contiguous handled prefix.
	rewind := make(map[int32]kgo.EpochOffset)
	for _, result := range partitions {
		next := result.next
		if err != nil {
			next = result.first
		}
		if next != nil {
			rewind[next.Partition] = kgo.EpochOffset{Epoch: next.LeaderEpoch, Offset: next.Offset}
		}
	}
	if len(rewind) > 0 && ctx.Err() == nil {
		c.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{c.topic: rewind})
		timer := time.NewTimer(c.timeout)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
}

func (c *Consumer) processPartition(ctx, workCtx context.Context, records []*kgo.Record) partitionResult {
	result := partitionResult{first: records[0]}
	for _, record := range records {
		if ctx.Err() != nil {
			result.next = record
			break
		}
		if err := c.handler.Handle(workCtx, record); err != nil {
			c.log.ErrorContext(ctx, "Kafka command offset retained", "partition", record.Partition, "offset", record.Offset, "err", err)
			result.next = record
			break
		}
		result.committed = record
	}
	return result
}

func (c *Consumer) commit(ctx context.Context, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return c.client.CommitRecords(ctx, records...)
}

func (c *Consumer) recordLag(ctx context.Context) {
	admin := kadm.NewClient(c.client)
	ticker := time.NewTicker(c.timeout)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			queryCtx, cancel := context.WithTimeout(ctx, c.timeout)
			groups, err := admin.Lag(queryCtx, c.group)
			cancel()
			if group, ok := groups[c.group]; err == nil && ok && group.Error() == nil {
				c.metrics.Lag(ctx, group.Lag.Total())
			}
		}
	}
}
