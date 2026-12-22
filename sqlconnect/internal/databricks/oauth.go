package databricks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/coreos/go-oidc/v3/oidc"
	"github.com/databricks/databricks-sql-go/auth/oauth"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/clientcredentials"
)

// m2mAuthenticator is the driver's OAuth M2M flow (auth/oauth/m2m) with every
// discovery and token request sent through client: the driver's own flow uses
// clients that can't be replaced, so they would skip the egress guard.
type m2mAuthenticator struct {
	clientID     string
	clientSecret string
	host         string
	client       *http.Client

	mu     sync.Mutex
	tokens oauth2.TokenSource
}

func newM2MAuthenticator(clientID, clientSecret, host string, client *http.Client) *m2mAuthenticator {
	return &m2mAuthenticator{clientID: clientID, clientSecret: clientSecret, host: host, client: client}
}

func (a *m2mAuthenticator) Authenticate(r *http.Request) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.tokens == nil {
		// The token source keeps this context to refresh tokens, so it must outlive the request.
		ctx := context.WithValue(context.Background(), oauth2.HTTPClient, a.client)
		tokenURL, err := a.tokenURL(ctx)
		if err != nil {
			return fmt.Errorf("looking up databricks oauth token endpoint: %w", err)
		}
		a.tokens = (&clientcredentials.Config{
			ClientID:     a.clientID,
			ClientSecret: a.clientSecret,
			TokenURL:     tokenURL,
			Scopes:       []string{"all-apis"},
		}).TokenSource(ctx)
	}
	token, err := a.tokens.Token()
	if err != nil {
		return err
	}
	token.SetAuthHeader(r)
	return nil
}

func (a *m2mAuthenticator) tokenURL(ctx context.Context) (string, error) {
	switch oauth.InferCloudFromHost(a.host) {
	case oauth.Unknown:
		return "", errors.New("unsupported cloud type")
	case oauth.Azure:
		return fmt.Sprintf("https://%s/oidc/oauth2/v2.0/token", a.host), nil
	}
	issuer := a.oidcIssuer(ctx)
	provider, err := oidc.NewProvider(oidc.InsecureIssuerURLContext(oidc.ClientContext(ctx, a.client), issuer), issuer)
	if err != nil {
		return "", err
	}
	return provider.Endpoint().TokenURL, nil
}

// oidcIssuer mirrors the driver's issuer lookup: a unified host advertises its
// account's issuer in /.well-known/databricks-config; any other host, or an
// unusable answer, uses https://<host>/oidc.
func (a *m2mAuthenticator) oidcIssuer(ctx context.Context) string {
	fallback := fmt.Sprintf("https://%s/oidc", a.host)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("https://%s/.well-known/databricks-config", a.host), nil)
	if err != nil {
		return fallback
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return fallback
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fallback
	}
	var meta struct {
		OIDCEndpoint string `json:"oidc_endpoint"`
		AccountID    string `json:"account_id"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&meta); err != nil || meta.OIDCEndpoint == "" {
		return fallback
	}
	const accountIDPlaceholder = "{account_id}"
	if strings.Contains(meta.OIDCEndpoint, accountIDPlaceholder) && meta.AccountID == "" {
		return fallback
	}
	issuer := strings.ReplaceAll(meta.OIDCEndpoint, accountIDPlaceholder, meta.AccountID)
	if u, err := url.Parse(issuer); err != nil || u.Scheme != "https" || !isDatabricksHost(u.Hostname()) || strings.Contains(issuer, accountIDPlaceholder) {
		return fallback
	}
	return issuer
}

func isDatabricksHost(host string) bool {
	host = strings.ToLower(host)
	for _, suffix := range []string{".databricks.com", ".cloud.databricks.us", ".azuredatabricks.net", ".databricks.azure.us", ".databricks.azure.cn"} {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}
