package main

// Redis Streams Consumer with Consumer Groups
// Consumer Group: multiple consumers share a stream, each gets a unique subset of messages
// Pending Entry List (PEL): tracks unacknowledged messages per consumer
// XACK: acknowledge = remove from PEL
// XAUTOCLAIM: reclaim messages from crashed consumers

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	redisAddr     = "localhost:6379"
	streamKey     = "metrics:stream"
	groupName     = "metrics-processors"
	consumerName  = "consumer-go-1"
	blockDuration = 2 * time.Second
)

func main() {
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx := context.Background()

	// Create consumer group (idempotent via MKSTREAM + ignore BUSYGROUP error)
	err := rdb.XGroupCreateMkStream(ctx, streamKey, groupName, "$").Err()
	// "$" = only new messages from now on
	// "0" = all existing messages in stream
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		log.Fatalf("create group: %v", err)
	}

	log.Printf("📥 Redis Streams consumer | stream=%s group=%s consumer=%s",
		streamKey, groupName, consumerName)
	log.Println("Waiting for messages. Ctrl+C to exit.")

	// First: check for any unacknowledged (pending) messages from previous run
	reclaimPending(ctx, rdb)

	ctx, cancel := context.WithCancel(ctx)
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
		<-sig
		cancel()
	}()

	for {
		if ctx.Err() != nil {
			log.Println("Shutting down...")
			break
		}

		// XREADGROUP: read new messages for this consumer
		// ">" = only messages not yet delivered to any consumer in the group
		streams, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    groupName,
			Consumer: consumerName,
			Streams:  []string{streamKey, ">"},
			Count:    10,
			Block:    blockDuration,
		}).Result()

		if err == redis.Nil {
			continue // timeout, no new messages — loop again
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("read error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		for _, stream := range streams {
			for _, msg := range stream.Messages {
				processStreamMessage(ctx, rdb, msg)
			}
		}
	}
}

func processStreamMessage(ctx context.Context, rdb *redis.Client, msg redis.XMessage) {
	svc, _ := msg.Values["service"].(string)
	metric, _ := msg.Values["metric"].(string)
	value, _ := msg.Values["value"].(string)
	unit, _ := msg.Values["unit"].(string)

	log.Printf("📨 [id=%s] service=%-15s metric=%-20s value=%s %s",
		msg.ID, svc, metric, value, unit)

	// Simulate processing
	time.Sleep(50 * time.Millisecond)

	// XACK: acknowledge = message processed, remove from PEL
	if err := rdb.XAck(ctx, streamKey, groupName, msg.ID).Err(); err != nil {
		log.Printf("  ⚠️  XACK failed: %v", err)
	}
}

func reclaimPending(ctx context.Context, rdb *redis.Client) {
	// XAUTOCLAIM: take over pending messages older than 30s (crashed consumer recovery)
	msgs, _, err := rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    groupName,
		Consumer: consumerName,
		MinIdle:  30 * time.Second,
		Start:    "0-0",
	}).Result()

	if err != nil {
		return // group may not have pending messages
	}

	if len(msgs) > 0 {
		log.Printf("♻️  Reclaiming %d pending messages...", len(msgs))
		for _, msg := range msgs {
			processStreamMessage(ctx, rdb, msg)
		}
	}
}
