package databricks

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

func TestM2MAuthenticator(t *testing.T) {
	const (
		host       = "dbc-test.cloud.databricks.com"
		blockedURL = "https://198.51.100.7/token" // RFC 5737 TEST-NET-2, refused by the test's control
	)
	denied := errors.New("denied")

	newServer := func(t *testing.T, tokenEndpoint string, redirectDiscovery bool) *httptest.Server {
		mux := http.NewServeMux()
		mux.HandleFunc("/oidc/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
			if redirectDiscovery {
				http.Redirect(w, r, blockedURL, http.StatusFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"issuer":"https://` + host + `/oidc","authorization_endpoint":"https://` + host + `/oidc/v1/authorize","token_endpoint":"` + tokenEndpoint + `","jwks_uri":"https://` + host + `/oidc/v1/keys"}`))
		})
		mux.HandleFunc("/oidc/v1/token", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
		})
		srv := httptest.NewTLSServer(mux)
		t.Cleanup(srv.Close)
		return srv
	}
	// newClient sends requests for host to srv, and refuses 198.51.100.7.
	newClient := func(srv *httptest.Server, seen *dialed) *http.Client {
		guarded := util.GuardedDialContext(true, func(_, address string, _ syscall.RawConn) error {
			seen.add(address)
			if h, _, _ := net.SplitHostPort(address); h == "198.51.100.7" {
				return denied
			}
			return nil
		})
		transport := srv.Client().Transport.(*http.Transport).Clone()
		transport.TLSClientConfig.ServerName = "example.com" // in httptest's certificate
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if h, _, _ := net.SplitHostPort(addr); h == host {
				addr = srv.Listener.Addr().String()
			}
			return guarded(ctx, network, addr)
		}
		return &http.Client{Transport: transport}
	}
	authenticate := func(client *http.Client) (*http.Request, error) {
		req, err := http.NewRequest(http.MethodGet, "https://"+host+"/sql", nil)
		require.NoError(t, err)
		return req, newM2MAuthenticator("id", "secret", host, client).Authenticate(req)
	}

	t.Run("fetches a token through the client", func(t *testing.T) {
		srv := newServer(t, "https://"+host+"/oidc/v1/token", false)
		var seen dialed
		req, err := authenticate(newClient(srv, &seen))
		require.NoError(t, err)
		require.Equal(t, "Bearer tok", req.Header.Get("Authorization"))
	})

	t.Run("refuses a token endpoint on a refused IP", func(t *testing.T) {
		srv := newServer(t, blockedURL, false)
		var seen dialed
		_, err := authenticate(newClient(srv, &seen))
		require.ErrorIs(t, err, denied)
		require.Contains(t, seen.addresses(), "198.51.100.7:443")
	})

	t.Run("refuses a discovery redirect to a refused IP", func(t *testing.T) {
		srv := newServer(t, "", true)
		var seen dialed
		_, err := authenticate(newClient(srv, &seen))
		require.ErrorIs(t, err, denied)
		require.Contains(t, seen.addresses(), "198.51.100.7:443")
	})
}

// dialed records dialled addresses; the transport dials from its own goroutines.
type dialed struct {
	mu   sync.Mutex
	list []string
}

func (d *dialed) add(address string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.list = append(d.list, address)
}

func (d *dialed) addresses() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.list)
}
