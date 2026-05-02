package cache

import "time"

// Entry is a versioned cache record with optional TTL.
type Entry struct {
	Key       string    `json:"key"`
	Value     []byte    `json:"value"`
	Version   uint64    `json:"version"`
	ExpiresAt time.Time `json:"expires_at"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// IsExpired reports whether the entry has passed its TTL.
func (e *Entry) IsExpired(now time.Time) bool {
	if e.ExpiresAt.IsZero() {
		return false
	}
	return now.After(e.ExpiresAt)
}

// Clone returns a deep copy safe for concurrent mutation.
func (e *Entry) Clone() *Entry {
	if e == nil {
		return nil
	}
	val := make([]byte, len(e.Value))
	copy(val, e.Value)
	return &Entry{
		Key:       e.Key,
		Value:     val,
		Version:   e.Version,
		ExpiresAt: e.ExpiresAt,
		CreatedAt: e.CreatedAt,
		UpdatedAt: e.UpdatedAt,
	}
}
