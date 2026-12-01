package httpapi

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/google/uuid"
)

type Landmark struct {
	X          float64 `json:"x"`
	Y          float64 `json:"y"`
	Z          float64 `json:"z"`
	Visibility float64 `json:"visibility"`
}

// Browser WebSocket cannot set Authorization; exchange the bearer for a one-use ticket.
func (a *API) liveTicket(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	ticket := uuid.NewString()
	if err := a.Redis.Set(ctx, "live:ticket:"+ticket, "valid", time.Minute).Err(); err != nil {
		a.failure(w, err)
		return
	}
	respond(w, 201, map[string]any{"ticket": ticket, "expires_in_seconds": 60})
}

type PoseFrame struct {
	Type        string     `json:"type"`
	TimestampMS int64      `json:"timestamp_ms"`
	Landmarks   []Landmark `json:"landmarks"`
}

func (f PoseFrame) Validate(previous int64) error {
	if f.Type != "pose" || f.TimestampMS < 0 || f.TimestampMS <= previous || len(f.Landmarks) != 33 {
		return fmt.Errorf("expected pose, increasing nonnegative timestamp_ms and 33 landmarks")
	}
	for _, p := range f.Landmarks {
		for _, v := range []float64{p.X, p.Y, p.Z, p.Visibility} {
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return fmt.Errorf("landmarks must be finite")
			}
		}
		if p.Visibility < 0 || p.Visibility > 1 {
			return fmt.Errorf("visibility must be between 0 and 1")
		}
	}
	return nil
}

// Transport foundation only. ACK means received and validated, not ML feedback.
func (a *API) live(w http.ResponseWriter, r *http.Request) {
	var origins []string
	for _, o := range a.Config.Origins {
		u, _ := url.Parse(o)
		origins = append(origins, u.Host)
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: origins})
	if err != nil {
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(32 << 10)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	// Active sockets must stop during server shutdown as Shutdown does not close hijacked connections.
	go func() {
		select {
		case <-a.Context.Done():
			cancel()
		case <-ctx.Done():
		}
	}()
	sessionID := uuid.NewString()
	write := func(v any) error {
		c, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		return wsjson.Write(c, conn, v)
	}
	if write(map[string]any{"type": "session", "session_id": sessionID, "feedback_enabled": false}) != nil {
		return
	}
	previous := int64(-1)
	// At most 30 frames per second, with a small burst allowance.
	tokens := 30.0
	last := time.Now()
	for {
		readCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		var frame PoseFrame
		err := wsjson.Read(readCtx, conn, &frame)
		stop()
		if err != nil {
			return
		}
		now := time.Now()
		tokens = math.Min(30, tokens+now.Sub(last).Seconds()*30)
		last = now
		if tokens < 1 {
			conn.Close(websocket.StatusPolicyViolation, "maximum 30 frames per second")
			return
		}
		tokens--
		if err := frame.Validate(previous); err != nil {
			conn.Close(websocket.StatusPolicyViolation, err.Error())
			return
		}
		previous = frame.TimestampMS
		if write(map[string]any{"type": "ack", "timestamp_ms": frame.TimestampMS}) != nil {
			return
		}
	}
}
