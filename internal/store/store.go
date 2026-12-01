package store

import (
	"context"
	_ "embed"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_init.sql
var schema string

type Analysis struct {
	ID        string          `json:"id"`
	Sport     string          `json:"sport"`
	Movement  string          `json:"movement"`
	ObjectKey string          `json:"object_key"`
	Status    string          `json:"status"`
	Result    json.RawMessage `json:"result"`
	CreatedAt time.Time       `json:"created_at"`
}

func Migrate(ctx context.Context, db *pgxpool.Pool) error {
	tx, err := db.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(902101)"); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, schema); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func Get(ctx context.Context, db *pgxpool.Pool, id string) (Analysis, error) {
	var a Analysis
	err := db.QueryRow(ctx, "SELECT id,sport,movement,object_key,status,result,created_at FROM analyses WHERE id=$1", id).Scan(&a.ID, &a.Sport, &a.Movement, &a.ObjectKey, &a.Status, &a.Result, &a.CreatedAt)
	return a, err
}
