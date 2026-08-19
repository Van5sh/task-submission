// Package ingest accepts call-completion webhooks and processes them.
package ingest

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/convin/webhook-ingest/internal/stats"
	"github.com/convin/webhook-ingest/internal/store"
)

// recordingWork stands in for downloading and transcoding a recording.
const recordingWork = 50 * time.Millisecond

// Service ingests webhook deliveries.
type Service struct {
	store *store.Store
	cache *stats.Cache
	rdb   *redis.Client
	log   *slog.Logger
}

// New builds a Service and hydrates the hot cache from durable stats.
func New(ctx context.Context, s *store.Store, c *stats.Cache, rdb *redis.Client, log *slog.Logger) (*Service, error) {
	svc := &Service{store: s, cache: c, rdb: rdb, log: log}
	if err := svc.loadCache(ctx); err != nil {
		return nil, err
	}
	return svc, nil
}

func (s *Service) loadCache(ctx context.Context) error {
	all, err := s.store.AllAccountStats(ctx)
	if err != nil {
		return err
	}
	snapshot := make(map[string]stats.AccountStats, len(all))
	for accountID, st := range all {
		snapshot[accountID] = stats.AccountStats{CallCount: st.CallCount, TotalDurationSec: st.TotalDurationSec}
	}
	s.cache.Load(snapshot)
	return nil
}

// Stats returns the cached totals for an account.
func (s *Service) Stats(accountID string) stats.AccountStats {
	return s.cache.Get(accountID)
}

// Ingest stores a delivery and kicks off processing. Processing runs
// asynchronously so the provider gets a fast acknowledgement.
func (s *Service) Ingest(ctx context.Context, evt Event) error {
	payload, err := json.Marshal(evt)
	if err != nil {
		return err
	}

	rec := store.Event{
		EventID:      evt.EventID,
		CallID:       evt.CallID,
		AccountID:    evt.AccountID,
		Status:       evt.Status,
		DurationSec:  evt.DurationSec,
		RecordingURL: evt.RecordingURL,
		OccurredAt:   evt.OccurredAt,
		Payload:      payload,
	}
	inserted, err := s.store.InsertEvent(ctx, rec)
	if err != nil {
		return err
	}
	if !inserted {
		s.log.Info("duplicate delivery ignored", "event_id", evt.EventID)
		return nil
	}
	if err := s.store.UpsertCall(ctx, rec); err != nil {
		return err
	}
	if rec.Status == "completed" {
		if err := s.store.IncrementAccountStats(ctx, rec.AccountID, rec.DurationSec); err != nil {
			return err
		}
		s.cache.Record(rec.AccountID, rec.DurationSec)
	}

	// Recordings are slow to fetch, so that part does not block the provider.
	if rec.RecordingURL != "" {
		go func() {
			if err := s.processRecording(context.Background(), rec); err != nil {
				s.log.Error("recording processing failed", "call_id", rec.CallID, "event_id", rec.EventID, "err", err)
			}
		}()
	}

	return nil
}

// processRecording downloads and transcodes the call recording, then marks
// the call as done.
func (s *Service) processRecording(ctx context.Context, rec store.Event) error {
	time.Sleep(recordingWork)
	return s.store.MarkRecordingProcessed(ctx, rec.CallID)
}
