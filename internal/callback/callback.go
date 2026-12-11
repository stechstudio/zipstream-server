// Package callback tells the app how a download ended.
package callback

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

// Sender POSTs signed callbacks, retrying failures.
type Sender struct {
	Client   *http.Client
	Attempts int                     // default 3
	Backoff  func(int) time.Duration // default 1s, 2s, ...
	Now      func() time.Time        // default time.Now
}

// Send delivers cb to url. An empty url does nothing.
func (s *Sender) Send(ctx context.Context, url string, secret []byte, cb protocol.Callback) error {
	if url == "" {
		return nil
	}
	body, err := json.Marshal(cb)
	if err != nil {
		return err
	}
	attempts := s.Attempts
	if attempts <= 0 {
		attempts = 3
	}
	var last error
	for attempt := 0; attempt < attempts; attempt++ {
		if attempt > 0 {
			wait := time.Duration(1<<(attempt-1)) * time.Second
			if s.Backoff != nil {
				wait = s.Backoff(attempt - 1)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(wait):
			}
		}
		if last = s.post(ctx, url, secret, body); last == nil {
			return nil
		}
	}
	return fmt.Errorf("callback to %s failed after %d attempts: %w", url, attempts, last)
}

func (s *Sender) post(ctx context.Context, url string, secret, body []byte) error {
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	ts := now().Unix()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set(protocol.HeaderTimestamp, strconv.FormatInt(ts, 10))
	req.Header.Set(protocol.HeaderSignature, protocol.Sign(secret, ts, body))
	res, err := s.Client.Do(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("callback returned %d", res.StatusCode)
	}
	return nil
}
