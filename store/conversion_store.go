package store

import (
	"log/slog"
	"sync"
)

// ConversionStore simulates a PostgreSQL database for tracking user conversions.
// Uses sync.Map for thread-safe concurrent access from multiple workflow goroutines.
type ConversionStore struct {
	conversions sync.Map // map[string]bool — userID -> converted
}

// NewConversionStore creates a new empty conversion store.
func NewConversionStore() *ConversionStore {
	return &ConversionStore{}
}

// MarkConverted records that a user has completed a conversion (e.g., signed up, purchased).
// This is called via the /api/v1/convert endpoint to simulate real-time conversion events.
func (s *ConversionStore) MarkConverted(userID string) {
	s.conversions.Store(userID, true)
	slog.Info("user marked as converted",
		"user_id", userID,
	)
}

// HasConverted checks whether a user has converted.
// This simulates a PostgreSQL query: SELECT converted FROM users WHERE id = $1
func (s *ConversionStore) HasConverted(userID string) bool {
	val, ok := s.conversions.Load(userID)
	if !ok {
		return false
	}
	return val.(bool)
}

// Reset clears all conversion data. Useful for testing.
func (s *ConversionStore) Reset() {
	s.conversions.Range(func(key, value interface{}) bool {
		s.conversions.Delete(key)
		return true
	})
	slog.Debug("conversion store reset")
}
