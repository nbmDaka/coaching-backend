package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"coaching/backend/internal/config"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func testAPI() *API {
	return &API{Config: config.Config{Token: "test-development-token", Origins: []string{"http://localhost:5173"}}, Context: context.Background()}
}
func TestBoundaries(t *testing.T) {
	h := testAPI().Handler()
	for _, tc := range []struct {
		name, method, path, body, token, origin string
		code                                    int
	}{
		{name: "liveness without dependencies", method: "GET", path: "/healthz", code: 200},
		{name: "requires authentication", method: "POST", path: "/v1/analyses", body: `{}`, code: 401},
		{name: "rejects foreign origin", method: "GET", path: "/healthz", origin: "http://evil.test", code: 403},
		{name: "rejects unknown fields", method: "POST", path: "/v1/analyses", token: "test-development-token", body: `{"extra":1}`, code: 400},
		{name: "rejects second JSON value", method: "POST", path: "/v1/analyses", token: "test-development-token", body: `{} {}`, code: 400},
		{name: "rejects invalid id", method: "GET", path: "/v1/analyses/nope", token: "test-development-token", code: 400},
		{name: "rejects invalid video type", method: "POST", path: "/v1/analyses", token: "test-development-token", body: `{"sport":"boxing","movement":"jab","content_type":"text/plain"}`, code: 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.token != "" {
				r.Header.Set("Authorization", "Bearer "+tc.token)
			}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.code {
				t.Fatalf("status %d, expected %d: %s", w.Code, tc.code, w.Body.String())
			}
		})
	}
}
func TestLiveReceivesPoseAndRejectsReplay(t *testing.T) {
	server := httptest.NewServer(testAPI().Handler())
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5e9)
	defer cancel()
	headers := http.Header{"Authorization": []string{"Bearer test-development-token"}, "Origin": []string{"http://localhost:5173"}}
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/v1/live", &websocket.DialOptions{HTTPHeader: headers})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	var greeting map[string]any
	if err = wsjson.Read(ctx, conn, &greeting); err != nil {
		t.Fatal(err)
	}
	if greeting["feedback_enabled"] != false {
		t.Fatal("must not advertise ML feedback")
	}
	frame := PoseFrame{Type: "pose", TimestampMS: 0, Landmarks: make([]Landmark, 33)}
	if err = wsjson.Write(ctx, conn, frame); err != nil {
		t.Fatal(err)
	}
	var ack map[string]any
	if err = wsjson.Read(ctx, conn, &ack); err != nil || ack["type"] != "ack" {
		t.Fatalf("ack: %v %v", ack, err)
	}
	if err = wsjson.Write(ctx, conn, frame); err != nil {
		t.Fatal(err)
	}
	err = wsjson.Read(ctx, conn, &ack)
	if websocket.CloseStatus(err) != websocket.StatusPolicyViolation {
		t.Fatalf("replayed timestamp should close socket: %v", err)
	}
}
