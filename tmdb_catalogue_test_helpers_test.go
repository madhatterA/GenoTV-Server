package main

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"
)

type catalogueTestStore struct {
	mu   sync.Mutex
	rows map[string]*storedResponse
}

func newFakeStore() *catalogueTestStore {
	return &catalogueTestStore{rows: map[string]*storedResponse{}}
}
func (s *catalogueTestStore) get(_ context.Context, key string) (*storedResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rows[key], nil
}
func (s *catalogueTestStore) put(_ context.Context, p *putRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[p.key] = &storedResponse{status: p.status, body: p.body, etag: p.etag, fresh: p.fresh, fetchedAt: time.Now(), kind: p.kind}
	return nil
}
func (*catalogueTestStore) flushHits(context.Context, map[string]int) error        { return nil }
func (*catalogueTestStore) staleWithHits(context.Context, int) ([]string, error)   { return nil, nil }
func (*catalogueTestStore) hotKeys(context.Context, int, string) ([]string, error) { return nil, nil }
func (*catalogueTestStore) prune(context.Context) error                            { return nil }
func (s *catalogueTestStore) countTitles(context.Context) (int, error)             { return len(s.rows), nil }
func discardLogger() *slog.Logger                                                  { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
