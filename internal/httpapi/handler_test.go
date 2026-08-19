package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/convin/webhook-ingest/internal/testutil"
)

func post(t *testing.T, url, body string) *http.Response {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestHealthz(t *testing.T) {
	srv, _ := testutil.NewServer(t)

	resp, err := http.Get(srv.URL + "/healthz")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
}

func TestWebhookRejectsMalformedJSON(t *testing.T) {
	srv, _ := testutil.NewServer(t)

	resp := post(t, srv.URL+"/webhooks/calls", `{not json`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", resp.StatusCode)
	}
}

func TestWebhookRejectsMissingEventID(t *testing.T) {
	srv, st := testutil.NewServer(t)
	_, callID, accountID := testutil.IDs(t, st)

	body := fmt.Sprintf(
		`{"call_id":%q,"account_id":%q,"status":"completed","duration_sec":10}`,
		callID, accountID)
	resp := post(t, srv.URL+"/webhooks/calls", body)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", resp.StatusCode)
	}
}

func TestWebhookRejectsUnknownStatus(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := fmt.Sprintf(
		`{"event_id":%q,"call_id":%q,"account_id":%q,"status":"exploded","duration_sec":10}`,
		eventID, callID, accountID)
	resp := post(t, srv.URL+"/webhooks/calls", body)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", resp.StatusCode)
	}
}

func TestAccountStatsEndpointRespondsJSON(t *testing.T) {
	srv, st := testutil.NewServer(t)
	_, _, accountID := testutil.IDs(t, st)

	resp, err := http.Get(srv.URL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		t.Fatalf("Content-Type is %q, want application/json", ct)
	}
}

func TestStatsEndpointHydratesFromDurableStore(t *testing.T) {
	s := testutil.NewStore(t)
	_, _, accountID := testutil.IDs(t, s)
	ctx := t.Context()

	if err := s.IncrementAccountStats(ctx, accountID, 30); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}
	if err := s.IncrementAccountStats(ctx, accountID, 12); err != nil {
		t.Fatalf("IncrementAccountStats: %v", err)
	}

	srv, _ := testutil.NewServer(t)
	resp, err := http.Get(srv.URL + "/accounts/" + accountID + "/stats")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var got struct {
		AccountID        string `json:"account_id"`
		CallCount        int64  `json:"call_count"`
		TotalDurationSec int64  `json:"total_duration_sec"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.AccountID != accountID || got.CallCount != 2 || got.TotalDurationSec != 42 {
		t.Fatalf("got %+v, want account_id=%s call_count=2 total_duration_sec=42", got, accountID)
	}
}

func TestStatsEndpointReflectsCompletedWebhook(t *testing.T) {
	srv, st := testutil.NewServer(t)
	eventID, callID, accountID := testutil.IDs(t, st)

	body := fmt.Sprintf(`{
	  "event_id": %q,
	  "call_id": %q,
	  "account_id": %q,
	  "status": "completed",
	  "duration_sec": 21,
	  "occurred_at": "2026-08-13T09:12:00Z"
	}`, eventID, callID, accountID)
	if resp := post(t, srv.URL+"/webhooks/calls", body); resp.StatusCode != http.StatusOK {
		t.Fatalf("got %d, want 200", resp.StatusCode)
	}

	deadline := time.Now().Add(time.Second)
	for {
		resp, err := http.Get(srv.URL + "/accounts/" + accountID + "/stats")
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		var got struct {
			CallCount        int64 `json:"call_count"`
			TotalDurationSec int64 `json:"total_duration_sec"`
		}
		err = json.NewDecoder(resp.Body).Decode(&got)
		_ = resp.Body.Close()
		if err == nil && got.CallCount == 1 && got.TotalDurationSec == 21 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stats endpoint never reflected completed call, last=%+v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
