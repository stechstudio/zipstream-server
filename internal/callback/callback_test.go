package callback

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

var secret = []byte("test-secret")

func sender() *Sender {
	return &Sender{Client: http.DefaultClient, Backoff: func(int) time.Duration { return 0 }}
}

func TestSendSigns(t *testing.T) {
	msg := "boom"
	want := protocol.Callback{ID: "abc", Status: protocol.StatusFailed, Bytes: 42, Error: &msg}
	got := make(chan protocol.Callback, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if err := protocol.Verify(secret, r.Header.Get(protocol.HeaderTimestamp), r.Header.Get(protocol.HeaderSignature), body, time.Now()); err != nil {
			t.Errorf("verify: %v", err)
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("content type %q", r.Header.Get("Content-Type"))
		}
		var cb protocol.Callback
		json.Unmarshal(body, &cb)
		got <- cb
		w.WriteHeader(204)
	}))
	defer s.Close()
	if err := sender().Send(context.Background(), s.URL, secret, want); err != nil {
		t.Fatal(err)
	}
	cb := <-got
	if cb.ID != "abc" || cb.Status != "failed" || cb.Bytes != 42 || cb.Error == nil || *cb.Error != "boom" {
		t.Fatalf("got %+v", cb)
	}
}

func counting(statuses ...int) (*httptest.Server, *atomic.Int32) {
	var n atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(n.Add(1)) - 1
		w.WriteHeader(statuses[min(i, len(statuses)-1)])
	})), &n
}

func TestSendRetries(t *testing.T) {
	s, n := counting(500, 500, 204)
	defer s.Close()
	if err := sender().Send(context.Background(), s.URL, secret, protocol.Callback{}); err != nil || n.Load() != 3 {
		t.Fatalf("err %v after %d", err, n.Load())
	}
}

func TestSendGivesUp(t *testing.T) {
	s, n := counting(500)
	defer s.Close()
	if err := sender().Send(context.Background(), s.URL, secret, protocol.Callback{}); err == nil || n.Load() != 3 {
		t.Fatalf("err %v after %d", err, n.Load())
	}
}

func TestSendEmptyURLDoesNothing(t *testing.T) {
	if err := sender().Send(context.Background(), "", secret, protocol.Callback{}); err != nil {
		t.Fatal(err)
	}
}
