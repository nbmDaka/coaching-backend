package events

import (
	"encoding/json"
	"github.com/google/uuid"
	"testing"
)

func TestResultValidation(t *testing.T) {
	good := Result{Version: 1, AnalysisID: uuid.NewString(), Status: "completed", Result: json.RawMessage(`{"timeline":[]}`)}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, modify := range []func(*Result){func(r *Result) { r.Version = 2 }, func(r *Result) { r.AnalysisID = "bad" }, func(r *Result) { r.Status = "queued" }, func(r *Result) { r.Result = nil }, func(r *Result) { r.Result = json.RawMessage(`null`) }} {
		r := good
		modify(&r)
		if r.Validate() == nil {
			t.Fatalf("accepted invalid result: %+v", r)
		}
	}
}
