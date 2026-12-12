package guard

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
)

func TestBlocked(t *testing.T) {
	blocked := []string{"127.0.0.1", "127.255.0.9", "10.1.2.3", "172.16.0.1", "192.168.1.1", "169.254.169.254",
		"100.64.0.1", "0.0.0.0", "224.0.0.1", "255.255.255.255", "::1", "fe80::1", "fd00::1", "::ffff:127.0.0.1",
		"::ffff:169.254.169.254", "::", "ff02::1", "fd00:ec2::254",
		// Forms that embed an IPv4 address, and old or special ranges.
		"::7f00:1", "::a9fe:a9fe", "64:ff9b:1::a9fe:a9fe", "2002:7f00:1::1", "2002:a9fe:a9fe::1",
		"::ffff:0:7f00:1", "fec0::1", "198.18.0.1", "192.0.0.1"}
	for _, s := range blocked {
		if !Blocked(netip.MustParseAddr(s)) {
			t.Errorf("%s not blocked", s)
		}
	}
	for _, s := range []string{"8.8.8.8", "52.216.0.1", "2600:1f18::1", "100.128.0.1", "172.32.0.1",
		"2002:808:808::1", "64:ff9b::808:808", "198.20.0.1"} {
		if Blocked(netip.MustParseAddr(s)) {
			t.Errorf("%s blocked", s)
		}
	}
}

func TestTransportRefusesLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	port := srv.URL[strings.LastIndexByte(srv.URL, ':'):]
	c := &http.Client{Transport: Transport(false)}
	for _, u := range []string{srv.URL, "http://localhost" + port, "http://[::ffff:127.0.0.1]" + port} {
		res, err := c.Get(u)
		if err == nil {
			res.Body.Close()
			t.Errorf("%s: reached", u)
			continue
		}
		if !errors.Is(err, ErrBlocked) && !strings.Contains(u, "ffff") {
			t.Errorf("%s: %v, want ErrBlocked", u, err)
		}
	}
}

func TestControl(t *testing.T) {
	if err := control(false)("tcp4", "169.254.169.254:80", nil); !errors.Is(err, ErrBlocked) {
		t.Errorf("metadata address: %v", err)
	}
	if err := control(false)("tcp4", "8.8.8.8:443", nil); err != nil {
		t.Errorf("public address: %v", err)
	}
	if err := control(true)("tcp4", "127.0.0.1:80", nil); err != nil {
		t.Errorf("allowed private: %v", err)
	}
}

func TestTransportFollowsRedirectsThroughTheCheck(t *testing.T) {
	// A redirect dials through the same transport, so a hop to a blocked
	// address fails like a direct request. Allow the first hop only.
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer target.Close()
	hop := httptest.NewServer(http.RedirectHandler(target.URL, http.StatusFound))
	defer hop.Close()
	tr := Transport(false)
	allowed := strings.TrimPrefix(hop.URL, "http://")
	inner := tr.DialContext
	tr.DialContext = nil
	c := &http.Client{Transport: &onceAllowed{tr: tr, inner: inner, allowed: allowed}}
	res, err := c.Get(hop.URL)
	if err == nil {
		res.Body.Close()
		t.Fatal("redirect to loopback reached")
	}
	if !errors.Is(err, ErrBlocked) {
		t.Fatalf("got %v, want ErrBlocked", err)
	}
}

func TestTransportAllowPrivate(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer srv.Close()
	res, err := (&http.Client{Transport: Transport(true)}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
}

// A proxy would make the connection on the server's behalf, past the check.
// (Go never proxies loopback, so a request can't show this.)
func TestTransportIgnoresProxyEnv(t *testing.T) {
	for _, allow := range []bool{false, true} {
		if Transport(allow).Proxy != nil {
			t.Errorf("Transport(%v) uses a proxy", allow)
		}
	}
}
