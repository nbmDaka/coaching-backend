package events

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

const Requests = "analysis.requests.v1"
const Results = "analysis.results.v1"

type Request struct {
	Version    int    `json:"version"`
	AnalysisID string `json:"analysis_id"`
	Sport      string `json:"sport"`
	Movement   string `json:"movement"`
	Bucket     string `json:"bucket"`
	ObjectKey  string `json:"object_key"`
}
type Result struct {
	Version    int             `json:"version"`
	AnalysisID string          `json:"analysis_id"`
	Status     string          `json:"status"`
	Result     json.RawMessage `json:"result"`
}

func (r Result) Validate() error {
	if r.Version != 1 {
		return fmt.Errorf("unsupported version")
	}
	if _, err := uuid.Parse(r.AnalysisID); err != nil {
		return fmt.Errorf("invalid analysis_id")
	}
	if r.Status != "completed" && r.Status != "failed" {
		return fmt.Errorf("invalid result status")
	}
	if len(r.Result) == 0 || string(r.Result) == "null" || !json.Valid(r.Result) {
		return fmt.Errorf("result is required")
	}
	return nil
}
func Writer(brokers []string) *kafka.Writer {
	return &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: Requests, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, WriteTimeout: 10 * time.Second}
}

// Transactional outbox: DB commit and Kafka publication can be retried safely.
// Delivery is at least once; the Python worker must deduplicate by analysis_id.
func Dispatch(ctx context.Context, db *pgxpool.Pool, w *kafka.Writer) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := dispatchOne(ctx, db, w); err != nil && ctx.Err() == nil {
				slog.Error("outbox dispatch failed", "error", err)
			}
		}
	}
}
func dispatchOne(ctx context.Context, db *pgxpool.Pool, w *kafka.Writer) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	rows, err := tx.Query(ctx, "SELECT id,analysis_id,payload FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 20 FOR UPDATE SKIP LOCKED")
	if err != nil {
		return err
	}
	type entry struct {
		id   int64
		key  string
		data []byte
	}
	var entries []entry
	for rows.Next() {
		var e entry
		if err := rows.Scan(&e.id, &e.key, &e.data); err != nil {
			rows.Close()
			return err
		}
		entries = append(entries, e)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, e := range entries {
		if err := w.WriteMessages(ctx, kafka.Message{Key: []byte(e.key), Value: e.data}); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "UPDATE outbox SET published_at=now() WHERE id=$1", e.id); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func Consume(ctx context.Context, db *pgxpool.Pool, reader *kafka.Reader) {
	for ctx.Err() == nil {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("fetch result", "error", err)
				pause(ctx)
			}
			continue
		}
		// Never fetch a later message before this one has been persisted and committed.
		for ctx.Err() == nil {
			var result Result
			err = json.Unmarshal(msg.Value, &result)
			if err == nil {
				err = result.Validate()
			}
			if err != nil {
				slog.Error("discarding invalid ML result", "partition", msg.Partition, "offset", msg.Offset, "error", err)
			} else {
				_, err = db.Exec(ctx, "UPDATE analyses SET status=$2,result=$3,updated_at=now() WHERE id=$1 AND status='queued'", result.AnalysisID, result.Status, result.Result)
				if err != nil {
					slog.Error("persist result", "error", err)
					pause(ctx)
					continue
				}
			}
			if err = reader.CommitMessages(ctx, msg); err != nil {
				slog.Error("commit result", "error", err)
				pause(ctx)
				continue
			}
			break
		}
	}
}
func pause(ctx context.Context) {
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
	}
}
