package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"coaching/backend/internal/config"
	"coaching/backend/internal/events"
	"coaching/backend/internal/httpapi"
	"coaching/backend/internal/store"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("application stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	db, err := pgxpool.New(startup, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = store.Migrate(startup, db); err != nil {
		return err
	}
	cache := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer cache.Close()
	objects, err := minio.New(cfg.S3Endpoint, &minio.Options{Creds: credentials.NewStaticV4(cfg.S3AccessKey, cfg.S3SecretKey, ""), Secure: cfg.S3Secure})
	if err != nil {
		return err
	}
	exists, err := objects.BucketExists(startup, cfg.S3Bucket)
	if err != nil {
		return err
	}
	if !exists {
		if err = objects.MakeBucket(startup, cfg.S3Bucket, minio.MakeBucketOptions{}); err != nil {
			return err
		}
	}
	writer := events.Writer(cfg.Brokers)
	defer writer.Close()
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.Brokers, Topic: events.Results, GroupID: "coaching-api-results-v1", MaxBytes: 2 << 20, CommitInterval: 0})
	defer reader.Close()
	workers, workerStop := context.WithCancel(ctx)
	defer workerStop()
	var wg sync.WaitGroup
	wg.Go(func() { events.Dispatch(workers, db, writer) })
	wg.Go(func() { events.Consume(workers, db, reader) })
	api := &httpapi.API{Config: cfg, DB: db, Redis: cache, S3: objects, Context: workers}
	server := &http.Server{Addr: cfg.Addr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	failed := make(chan error, 1)
	go func() { slog.Info("API listening", "address", cfg.Addr); failed <- server.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err = <-failed:
	}
	workerStop()
	shutdown, closeShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeShutdown()
	if shutdownErr := server.Shutdown(shutdown); shutdownErr != nil {
		server.Close()
		if err == nil {
			err = shutdownErr
		}
	}
	reader.Close()
	wg.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
