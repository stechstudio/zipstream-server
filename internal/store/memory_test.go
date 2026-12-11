package store

import (
	"testing"
	"time"

	"github.com/stechstudio/zipstream-server/internal/protocol"
)

func TestTakeIsOneTime(t *testing.T) {
	m := NewMemory(time.Now)
	m.Put("a", Entry{List: protocol.List{Name: "x.zip"}, Size: 3}, time.Minute)
	e, ok := m.Take("a")
	if !ok || e.List.Name != "x.zip" || e.Size != 3 {
		t.Fatalf("got %+v %v", e, ok)
	}
	if _, ok := m.Take("a"); ok {
		t.Fatal("second take succeeded")
	}
	if _, ok := m.Take("missing"); ok {
		t.Fatal("missing id found")
	}
}

func TestTakeExpired(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMemory(func() time.Time { return now })
	m.Put("a", Entry{}, 60*time.Second)
	now = now.Add(61 * time.Second)
	if _, ok := m.Take("a"); ok {
		t.Fatal("expired entry taken")
	}
}

func TestPutSweepsExpired(t *testing.T) {
	now := time.Unix(1000, 0)
	m := NewMemory(func() time.Time { return now })
	m.Put("a", Entry{}, time.Second)
	now = now.Add(2 * time.Second)
	m.Put("b", Entry{}, time.Second)
	if m.Len() != 1 {
		t.Fatalf("%d entries kept", m.Len())
	}
}
