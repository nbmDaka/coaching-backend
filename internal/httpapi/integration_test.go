package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"coaching/backend/internal/config"
	"coaching/backend/internal/events"
	"coaching/backend/internal/store"
	"github.com/coder/websocket"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

// Real infrastructure smoke test; the result producer simulates the Python contract.
func TestIntegrationVideoPipeline(t *testing.T) {
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 and start Compose infrastructure")
	}
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	db, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = store.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	s3, err := minio.New(cfg.S3Endpoint, &minio.Options{Creds: credentials.NewStaticV4(cfg.S3AccessKey, cfg.S3SecretKey, ""), Secure: cfg.S3Secure})
	if err != nil {
		t.Fatal(err)
	}
	exists, err := s3.BucketExists(ctx, cfg.S3Bucket)
	if err != nil {
		t.Fatal(err)
	}
	if !exists {
		if err = s3.MakeBucket(ctx, cfg.S3Bucket, minio.MakeBucketOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	cache := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer cache.Close()
	api := &API{Config: cfg, DB: db, Redis: cache, S3: s3, Context: ctx}
	server := httptest.NewServer(api.Handler())
	defer server.Close()
	call := func(method, path, body string, expected int) []byte {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, method, server.URL+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+cfg.Token)
		req.Header.Set("Content-Type", "application/json")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body)
		if res.StatusCode != expected {
			t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, data)
		}
		return data
	}
	var created struct {
		ID     string `json:"id"`
		Upload struct {
			URL    string            `json:"url"`
			Fields map[string]string `json:"fields"`
		} `json:"upload"`
	}
	if err = json.Unmarshal(call("POST", "/v1/analyses", `{"sport":"boxing","movement":"jab","content_type":"video/mp4"}`, 201), &created); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		s3.RemoveObject(cleanup, cfg.S3Bucket, "uploads/"+created.ID+"/source", minio.RemoveObjectOptions{})
		db.Exec(cleanup, "DELETE FROM outbox WHERE analysis_id=$1", created.ID)
		db.Exec(cleanup, "DELETE FROM analyses WHERE id=$1", created.ID)
	}()
	call("POST", "/v1/analyses/"+created.ID+"/complete-upload", "", 409)
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for k, v := range created.Upload.Fields {
		if err = form.WriteField(k, v); err != nil {
			t.Fatal(err)
		}
	}
	file, err := form.CreateFormFile("file", "sample.mp4")
	if err != nil {
		t.Fatal(err)
	}
	file.Write([]byte("transport test fixture, not a decodable video"))
	form.Close()
	req, _ := http.NewRequestWithContext(ctx, "POST", created.Upload.URL, &body)
	req.Header.Set("Content-Type", form.FormDataContentType())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	uploaded, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode >= 300 {
		t.Fatalf("upload: %d %s", res.StatusCode, uploaded)
	}
	call("POST", "/v1/analyses/"+created.ID+"/complete-upload", "", 202)
	call("POST", "/v1/analyses/"+created.ID+"/complete-upload", "", 200)
	var count int
	if err = db.QueryRow(ctx, "SELECT count(*) FROM outbox WHERE analysis_id=$1", created.ID).Scan(&count); err != nil || count != 1 {
		t.Fatalf("duplicate submission: count=%d err=%v", count, err)
	}
	writer := events.Writer(cfg.Brokers)
	defer writer.Close()
	workerCtx, stopWorkers := context.WithCancel(ctx)
	dispatchDone := make(chan struct{})
	go func() { defer close(dispatchDone); events.Dispatch(workerCtx, db, writer) }()
	// Use a temporary group to read all partitions, without changing the Python group's offsets.
	requests := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.Brokers, Topic: events.Requests, GroupID: "smoke-" + uuid.NewString(), StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
	defer requests.Close()
	for {
		msg, err := requests.ReadMessage(ctx)
		if err != nil {
			stopWorkers()
			<-dispatchDone
			t.Fatal(err)
		}
		if string(msg.Key) == created.ID {
			var event events.Request
			if err = json.Unmarshal(msg.Value, &event); err != nil || event.ObjectKey != "uploads/"+created.ID+"/source" {
				t.Fatalf("invalid event %s", msg.Value)
			}
			break
		}
	}
	stopWorkers()
	<-dispatchDone
	results := kafka.NewReader(kafka.ReaderConfig{Brokers: cfg.Brokers, Topic: events.Results, GroupID: "smoke-results-" + uuid.NewString(), StartOffset: kafka.FirstOffset, MinBytes: 1, MaxBytes: 2 << 20})
	defer results.Close()
	resultCtx, stopResults := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); events.Consume(resultCtx, db, results) }()
	defer func() { stopResults(); <-done }()
	producer := &kafka.Writer{Addr: kafka.TCP(cfg.Brokers...), Topic: events.Results, RequiredAcks: kafka.RequireAll}
	defer producer.Close()
	payload := fmt.Sprintf(`{"version":1,"analysis_id":%q,"status":"completed","result":{"timeline":[]}}`, created.ID)
	if err = producer.WriteMessages(ctx, kafka.Message{Key: []byte(created.ID), Value: []byte(payload)}); err != nil {
		t.Fatal(err)
	}
	for {
		var a store.Analysis
		if err = json.Unmarshal(call("GET", "/v1/analyses/"+created.ID, "", 200), &a); err != nil {
			t.Fatal(err)
		}
		if a.Status == "completed" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	var ticket struct {
		Ticket string `json:"ticket"`
	}
	if err = json.Unmarshal(call("POST", "/v1/live/tickets", "", 201), &ticket); err != nil {
		t.Fatal(err)
	}
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/live?ticket=" + ticket.Ticket
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	conn.CloseNow()
	replay, response, err := websocket.Dial(ctx, wsURL, nil)
	if replay != nil {
		replay.CloseNow()
	}
	if err == nil || response == nil || response.StatusCode != 401 {
		t.Fatalf("ticket replay should be unauthorized: %v", err)
	}
}
