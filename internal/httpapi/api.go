package httpapi

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"coaching/backend/internal/config"
	"coaching/backend/internal/events"
	"coaching/backend/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/minio/minio-go/v7"
	"github.com/redis/go-redis/v9"
	"github.com/segmentio/kafka-go"
)

type API struct {
	Config  config.Config
	DB      *pgxpool.Pool
	Redis   *redis.Client
	S3      *minio.Client
	Context context.Context
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { respond(w, 200, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /readyz", a.ready)
	mux.HandleFunc("POST /v1/analyses", a.create)
	mux.HandleFunc("GET /v1/analyses/{id}", a.get)
	mux.HandleFunc("POST /v1/analyses/{id}/complete-upload", a.complete)
	mux.HandleFunc("GET /v1/live", a.live)
	mux.HandleFunc("POST /v1/live/tickets", a.liveTicket)
	return a.middleware(mux)
}

func (a *API) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", uuid.NewString())
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-store")
		if origin := r.Header.Get("Origin"); origin != "" {
			w.Header().Add("Vary", "Origin")
			allowed := false
			for _, o := range a.Config.Origins {
				if o == origin {
					allowed = true
				}
			}
			if !allowed {
				problem(w, 403, "origin is not allowed")
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(204)
			return
		}
		authorized := subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.Config.Token)) == 1
		if !authorized && r.Method == http.MethodGet && r.URL.Path == "/v1/live" && r.URL.Query().Get("ticket") != "" {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			value, err := a.Redis.GetDel(ctx, "live:ticket:"+r.URL.Query().Get("ticket")).Result()
			cancel()
			authorized = err == nil && value == "valid"
		}
		if strings.HasPrefix(r.URL.Path, "/v1/") && !authorized {
			problem(w, 401, "bearer token required")
			return
		}
		defer func() {
			if v := recover(); v != nil {
				slog.Error("request panic", "request_id", w.Header().Get("X-Request-ID"))
				problem(w, 500, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}
func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	checks := map[string]bool{}
	checks["postgres"] = a.DB.Ping(ctx) == nil
	checks["redis"] = a.Redis.Ping(ctx).Err() == nil
	exists, err := a.S3.BucketExists(ctx, a.Config.S3Bucket)
	checks["s3"] = err == nil && exists
	conn, err := (&kafka.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp", a.Config.Brokers[0])
	checks["kafka"] = err == nil
	if conn != nil {
		conn.Close()
	}
	status := 200
	for _, ok := range checks {
		if !ok {
			status = 503
		}
	}
	respond(w, status, checks)
}
func (a *API) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Sport       string `json:"sport"`
		Movement    string `json:"movement"`
		ContentType string `json:"content_type"`
	}
	if !decode(w, r, &in) {
		return
	}
	in.Sport = strings.TrimSpace(in.Sport)
	in.Movement = strings.TrimSpace(in.Movement)
	if in.Sport == "" || in.Movement == "" || len(in.Sport) > 80 || len(in.Movement) > 120 {
		problem(w, 400, "sport and movement are required (max 80 and 120 bytes)")
		return
	}
	if !validVideoType(in.ContentType) {
		problem(w, 400, "content_type must be video/mp4, video/webm or video/quicktime")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	id := uuid.NewString()
	key := "uploads/" + id + "/source"
	// A POST policy bounds both the MIME field and upload size at the object store.
	policy := minio.NewPostPolicy()
	policy.SetBucket(a.Config.S3Bucket)
	policy.SetKey(key)
	policy.SetExpires(time.Now().Add(15 * time.Minute))
	policy.SetContentType(in.ContentType)
	policy.SetContentLengthRange(1, 500<<20)
	u, fields, err := a.S3.PresignedPostPolicy(ctx, policy)
	if err != nil {
		a.failure(w, err)
		return
	}
	_, err = a.DB.Exec(ctx, "INSERT INTO analyses(id,sport,movement,object_key) VALUES($1,$2,$3,$4)", id, in.Sport, in.Movement, key)
	if err != nil {
		a.failure(w, err)
		return
	}
	respond(w, 201, map[string]any{"id": id, "status": "uploading", "upload": map[string]any{"method": "POST", "url": u.String(), "fields": fields, "expires_in_seconds": 900, "max_bytes": 500 << 20}})
}
func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, ok := analysisID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	result, err := store.Get(ctx, a.DB, id)
	if errors.Is(err, pgx.ErrNoRows) {
		problem(w, 404, "analysis not found")
		return
	}
	if err != nil {
		a.failure(w, err)
		return
	}
	respond(w, 200, result)
}
func (a *API) complete(w http.ResponseWriter, r *http.Request) {
	id, ok := analysisID(w, r)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	tx, err := a.DB.Begin(ctx)
	if err != nil {
		a.failure(w, err)
		return
	}
	defer tx.Rollback(ctx)
	var sport, movement, key, status string
	err = tx.QueryRow(ctx, "SELECT sport,movement,object_key,status FROM analyses WHERE id=$1 FOR UPDATE", id).Scan(&sport, &movement, &key, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		problem(w, 404, "analysis not found")
		return
	}
	if err != nil {
		a.failure(w, err)
		return
	}
	if status != "uploading" {
		respond(w, 200, map[string]string{"id": id, "status": status})
		return
	}
	info, err := a.S3.StatObject(ctx, a.Config.S3Bucket, key, minio.StatObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			problem(w, 409, "upload video before completing")
			return
		}
		a.failure(w, err)
		return
	}
	if info.Size < 1 || info.Size > 500<<20 || !validVideoType(info.ContentType) {
		problem(w, 400, "invalid uploaded video size or content type")
		return
	}
	event, _ := json.Marshal(events.Request{Version: 1, AnalysisID: id, Sport: sport, Movement: movement, Bucket: a.Config.S3Bucket, ObjectKey: key})
	if _, err = tx.Exec(ctx, "UPDATE analyses SET status='queued',updated_at=now() WHERE id=$1", id); err == nil {
		_, err = tx.Exec(ctx, "INSERT INTO outbox(analysis_id,payload) VALUES($1,$2)", id, event)
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err != nil {
		a.failure(w, err)
		return
	}
	respond(w, 202, map[string]string{"id": id, "status": "queued"})
}
func validVideoType(t string) bool {
	return t == "video/mp4" || t == "video/webm" || t == "video/quicktime"
}
func analysisID(w http.ResponseWriter, r *http.Request) (string, bool) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		problem(w, 400, "invalid analysis id")
		return "", false
	}
	return id.String(), true
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		problem(w, 400, "invalid JSON body")
		return false
	}
	if err := d.Decode(new(any)); err != io.EOF {
		problem(w, 400, "expected a single JSON object")
		return false
	}
	return true
}
func respond(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
func problem(w http.ResponseWriter, status int, message string) {
	respond(w, status, map[string]string{"error": message})
}
func (a *API) failure(w http.ResponseWriter, err error) {
	slog.Error("request failed", "request_id", w.Header().Get("X-Request-ID"), "error", err)
	problem(w, 500, "internal error")
}
