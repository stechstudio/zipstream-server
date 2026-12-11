package protocol

import (
	"strconv"
	"testing"
	"time"
)

var secret = []byte("test-secret")

func TestSignVector(t *testing.T) {
	got := Sign(secret, 1700000000, []byte(`{"v":1}`))
	if got != "00fd961923af80f87dd5b43adf0802e250b251524e3bb05fff8958f57355f713" {
		t.Fatalf("got %s", got)
	}
}

func TestVerifySkew(t *testing.T) {
	body := []byte(`{"v":1}`)
	now := time.Unix(1700000000, 0)
	for _, c := range []struct {
		offset int64
		want   string
	}{{-301, CodeExpired}, {301, CodeExpired}, {-299, ""}, {299, ""}} {
		ts := now.Unix() + c.offset
		err := Verify(secret, strconv.FormatInt(ts, 10), Sign(secret, ts, body), body, now)
		if c.want == "" && err != nil {
			t.Fatalf("offset %d: unexpected %v", c.offset, err)
		}
		if c.want != "" && (err == nil || err.Code != c.want || err.Status != 401) {
			t.Fatalf("offset %d: got %v", c.offset, err)
		}
	}
	if err := Verify(secret, "", "x", body, now); err == nil || err.Code != CodeExpired {
		t.Fatalf("missing timestamp: got %v", err)
	}
}

func TestVerifyMismatch(t *testing.T) {
	body := []byte(`{"v":1}`)
	now := time.Unix(1700000000, 0)
	err := Verify(secret, "1700000000", Sign([]byte("other"), 1700000000, body), body, now)
	if err == nil || err.Code != CodeBadSignature || err.Status != 401 {
		t.Fatalf("got %v", err)
	}
}
