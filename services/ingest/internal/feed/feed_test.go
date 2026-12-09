package feed

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestExtract(t *testing.T) {
	var doc any
	_ = json.Unmarshal([]byte(`{"data":[{"price":"101.5"},{"price":3}],"n":7}`), &doc)
	cases := map[string]float64{"data.0.price": 101.5, "data.1.price": 3, "n": 7}
	for path, want := range cases {
		if got, err := Extract(doc, path); err != nil || got != want {
			t.Errorf("%s = %v %v", path, got, err)
		}
	}
	for _, bad := range []string{"data.2.price", "data.x", "missing", "data"} {
		if _, err := Extract(doc, bad); !errors.Is(err, ErrNoValue) {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestOutcome(t *testing.T) {
	for _, c := range []struct {
		v    float64
		op   string
		want string
	}{{5, "gt", "YES"}, {4, "gt", "NO"}, {4, "gte", "YES"}, {3, "lt", "YES"}, {4, "lte", "YES"}, {5, "lte", "NO"}} {
		if got, _ := Outcome(c.v, c.op, 4); got != c.want {
			t.Errorf("%v %s 4 = %s", c.v, c.op, got)
		}
	}
}

func TestReadsAllowedServer(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"temp":{"max":21.5}}`))
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	c := NewClient(Config{Hosts: []string{u.Hostname()}, AllowPrivate: true})
	v, err := c.Read(context.Background(), Spec{Source: "http_json", Ref: srv.URL, Path: "temp.max"})
	if err != nil || v != 21.5 {
		t.Fatalf("read %v %v", v, err)
	}
}

func TestBlocksPrivateAddressesAndRedirects(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://169.254.169.254/latest/meta-data", http.StatusFound)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)

	// Allowlisted name, but it resolves to loopback: refused at dial time.
	strict := NewClient(Config{Hosts: []string{u.Hostname()}})
	_, err := strict.Read(context.Background(), Spec{Source: "http_json", Ref: "https://" + u.Host + "/"})
	if !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("loopback dial allowed: %v", err)
	}
	// Plain http is refused outright.
	if _, err := strict.Read(context.Background(), Spec{Source: "http_json", Ref: srv.URL}); !errors.Is(err, ErrNotAllowed) {
		t.Fatalf("http allowed: %v", err)
	}
	// Redirects are not followed.
	loose := NewClient(Config{Hosts: []string{u.Hostname()}, AllowPrivate: true})
	_, err = loose.Read(context.Background(), Spec{Source: "http_json", Ref: srv.URL})
	var se *StatusError
	if !errors.As(err, &se) || se.Code != http.StatusFound {
		t.Fatalf("redirect followed: %v", err)
	}
	if Retryable(err) {
		t.Fatal("redirect should not be retried")
	}
}
