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
		awsHost    = "dbc-test.cloud.databricks.com"
		blockedIP  = "198.51.100.7" // RFC 5737 TEST-NET-2, refused by the test's control
		blockedURL = "https://" + blockedIP + "/token"
	)
	denied := errors.New("denied")

	discovery := func(tokenEndpoint string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"issuer":"https://unused","authorization_endpoint":"https://unused/authorize","token_endpoint":"` + tokenEndpoint + `","jwks_uri":"https://unused/keys"}`))
		}
	}
	token := func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
	}

	// authenticate serves every hostname from one TLS server with routes, keyed by path, and refuses blockedIP.
	// It returns the Authorization header set, the "host/path" of each request and the addresses dialled.
	authenticate := func(t *testing.T, host string, routes map[string]http.HandlerFunc) (string, []string, []string, error) {
		var requests, seen recorder
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.add(r.Host + r.URL.Path)
			if route, ok := routes[r.URL.Path]; ok {
				route(w, r)
				return
			}
			http.NotFound(w, r)
		}))
		t.Cleanup(srv.Close)

		guarded := util.GuardedDialContext(true, func(_, address string, _ syscall.RawConn) error {
			seen.add(address)
			if h, _, _ := net.SplitHostPort(address); h == blockedIP {
				return denied
			}
			return nil
		})
		transport := srv.Client().Transport.(*http.Transport).Clone()
		transport.TLSClientConfig.ServerName = "example.com" // in httptest's certificate
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if h, _, _ := net.SplitHostPort(addr); net.ParseIP(h) == nil {
				addr = srv.Listener.Addr().String()
			}
			return guarded(ctx, network, addr)
		}

		req, err := http.NewRequest(http.MethodGet, "https://"+host+"/sql", nil)
		require.NoError(t, err)
		err = newM2MAuthenticator("id", "secret", host, &http.Client{Transport: transport}).Authenticate(req)
		return req.Header.Get("Authorization"), requests.list(), seen.list(), err
	}

	t.Run("fetches a token through the client", func(t *testing.T) {
		auth, _, _, err := authenticate(t, awsHost, map[string]http.HandlerFunc{
			"/oidc/.well-known/openid-configuration": discovery("https://" + awsHost + "/oidc/v1/token"),
			"/oidc/v1/token":                         token,
		})
		require.NoError(t, err)
		require.Equal(t, "Bearer tok", auth)
	})

	t.Run("refuses a token endpoint on a refused IP", func(t *testing.T) {
		_, _, seen, err := authenticate(t, awsHost, map[string]http.HandlerFunc{
			"/oidc/.well-known/openid-configuration": discovery(blockedURL),
		})
		require.ErrorIs(t, err, denied)
		require.Contains(t, seen, blockedIP+":443")
	})

	t.Run("refuses a discovery redirect to a refused IP", func(t *testing.T) {
		_, _, seen, err := authenticate(t, awsHost, map[string]http.HandlerFunc{
			"/oidc/.well-known/openid-configuration": func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, blockedURL, http.StatusFound)
			},
		})
		require.ErrorIs(t, err, denied)
		require.Contains(t, seen, blockedIP+":443")
	})

	t.Run("an azure host uses the token url on the host, without discovery", func(t *testing.T) {
		const azureHost = "adb-123.4.azuredatabricks.net"
		auth, requests, _, err := authenticate(t, azureHost, map[string]http.HandlerFunc{
			"/oidc/oauth2/v2.0/token": token,
		})
		require.NoError(t, err)
		require.Equal(t, "Bearer tok", auth)
		require.Equal(t, []string{azureHost + "/oidc/oauth2/v2.0/token"}, requests)
	})

	t.Run("a unified host uses the issuer it advertises", func(t *testing.T) {
		const accountsHost = "accounts.cloud.databricks.com"
		auth, requests, _, err := authenticate(t, awsHost, map[string]http.HandlerFunc{
			"/.well-known/databricks-config": func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"oidc_endpoint":"https://` + accountsHost + `/oidc/accounts/{account_id}","account_id":"acc"}`))
			},
			"/oidc/accounts/acc/.well-known/openid-configuration": discovery("https://" + accountsHost + "/oidc/accounts/acc/v1/token"),
			"/oidc/accounts/acc/v1/token":                         token,
		})
		require.NoError(t, err)
		require.Equal(t, "Bearer tok", auth)
		require.Contains(t, requests, accountsHost+"/oidc/accounts/acc/.well-known/openid-configuration")
	})

	t.Run("an untrusted issuer falls back to the host's", func(t *testing.T) {
		const untrustedHost = "issuer.example.com"
		auth, requests, _, err := authenticate(t, awsHost, map[string]http.HandlerFunc{
			"/.well-known/databricks-config": func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(`{"oidc_endpoint":"https://` + untrustedHost + `/oidc"}`))
			},
			"/oidc/.well-known/openid-configuration": discovery("https://" + awsHost + "/oidc/v1/token"),
			"/oidc/v1/token":                         token,
		})
		require.NoError(t, err)
		require.Equal(t, "Bearer tok", auth)
		require.Contains(t, requests, awsHost+"/oidc/.well-known/openid-configuration")
		for _, request := range requests {
			require.NotContains(t, request, untrustedHost)
		}
	})
}

// recorder collects strings from concurrent goroutines: the transport dials and the server handles requests on
// their own.
type recorder struct {
	mu    sync.Mutex
	items []string
}

func (r *recorder) add(item string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.items = append(r.items, item)
}

func (r *recorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.items)
}
