package guard

import (
	"context"
	"net"
	"net/http"
)

// onceAllowed lets one address through the check, to stand in for a public
// server that redirects somewhere private.
type onceAllowed struct {
	tr      *http.Transport
	inner   func(ctx context.Context, network, addr string) (net.Conn, error)
	allowed string
}

func (o *onceAllowed) RoundTrip(r *http.Request) (*http.Response, error) {
	tr := o.tr.Clone()
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == o.allowed {
			return (&net.Dialer{}).DialContext(ctx, network, addr)
		}
		return o.inner(ctx, network, addr)
	}
	return tr.RoundTrip(r)
}
