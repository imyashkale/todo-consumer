// Command todo-consumer is a long-running Kafka consumer meant to run as a
// Kubernetes Deployment inside the cluster. It is the reading side of
// todo-producer.
//
// It joins the consumer group KAFKA_GROUP, reads the JSON "todo.created"
// events on KAFKA_TOPIC and logs each todo. Offsets are committed only after a
// batch has been handled, so a restart resumes where it left off and no event
// is skipped (at-least-once). A new group starts from the oldest event. It
// stops cleanly on SIGTERM/SIGINT.
//
// Configuration (environment variables):
//
//	KAFKA_BROKERS  comma-separated seed brokers (default: my-cluster-kafka-bootstrap.kafka.svc:9092)
//	KAFKA_TOPIC    topic to read from           (default: test)
//	KAFKA_GROUP    consumer group id            (default: todo-consumer)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Todo is the event payload. It mirrors the Todo model of the todo service and
// of todo-producer, so events decode with the same struct.
type Todo struct {
	Name   string `json:"name"`
	Active bool   `json:"active"`
}

// getenv returns the value of the environment variable key, or def if it is unset or empty.
func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// header returns the value of the record header key, or "" if it is absent.
func header(rec *kgo.Record, key string) string {
	for _, h := range rec.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// handle processes one record. Events of another type and payloads that do
// not decode are logged and skipped, so one bad record never blocks the
// partition.
func handle(rec *kgo.Record) {
	if et := header(rec, "event-type"); et != "todo.created" {
		log.Printf("skipped event-type=%q key=%s partition=%d offset=%d",
			et, rec.Key, rec.Partition, rec.Offset)
		return
	}
	var todo Todo
	if err := json.Unmarshal(rec.Value, &todo); err != nil {
		log.Printf("FAILED decode key=%s partition=%d offset=%d: %v",
			rec.Key, rec.Partition, rec.Offset, err)
		return
	}
	log.Printf("consumed %s active=%t topic=%s partition=%d offset=%d",
		todo.Name, todo.Active, rec.Topic, rec.Partition, rec.Offset)
}

func main() {
	// Read configuration. The defaults point at the in-cluster Strimzi bootstrap service.
	brokers := strings.Split(getenv("KAFKA_BROKERS", "my-cluster-kafka-bootstrap.kafka.svc:9092"), ",")
	topic := getenv("KAFKA_TOPIC", "test")
	group := getenv("KAFKA_GROUP", "todo-consumer")

	// ctx is cancelled when Kubernetes stops the pod (SIGTERM) or on Ctrl+C,
	// which ends the poll loop below.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Auto-commit is off: offsets are committed by hand after each batch is
	// handled, so a crash replays unhandled events instead of losing them.
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // new group: read from the oldest event
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		log.Fatalf("kafka client: %v", err)
	}
	defer client.Close() // leave the group and close broker connections on exit

	log.Printf("consuming topic %q as group %q via %v", topic, group, brokers)

	consumed := 0
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil || fetches.IsClientClosed() {
			break
		}
		// A fetch error is logged; the client keeps retrying on the next poll.
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Printf("FAILED fetch topic=%s partition=%d: %v", t, p, err)
			}
		})

		fetches.EachRecord(func(rec *kgo.Record) {
			handle(rec)
			consumed++
		})

		if err := client.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Printf("FAILED commit: %v", err)
		}
	}

	// ctx is already cancelled: commit what was handled with a fresh, short context.
	commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.CommitUncommittedOffsets(commitCtx); err != nil {
		log.Printf("FAILED final commit: %v", err)
	}
	log.Printf("shutting down after %d records", consumed)
}
