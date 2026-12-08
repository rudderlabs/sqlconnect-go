package snowflake

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"database/sql/driver"
	"encoding/json"
	"encoding/pem"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/stretchr/testify/require"
	"github.com/youmark/pkcs8"
)

func TestConnectorConfigParity(t *testing.T) {
	logger := gosnowflake.GetLogger()
	previousLevel := logger.GetLogLevelInt()
	require.NoError(t, logger.SetLogLevel("OFF"))
	t.Cleanup(func() { require.NoError(t, logger.SetLogLevelInt(previousLevel)) })

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	const passphrase = "fixture passphrase"
	plainKey := parityPEM(t, key, "PRIVATE KEY", nil)
	encryptedKey := parityPEM(t, key, "ENCRYPTED PRIVATE KEY", []byte(passphrase))

	for _, tc := range []struct {
		name      string
		configure func(*Config)
	}{
		{"locator", func(c *Config) { c.Account = "xy12345" }},
		{"locator and region", func(c *Config) { c.Account = "xy12345.us-east-1" }},
		{"locator and region and cloud", func(c *Config) { c.Account = "xy12345.us-east-1.aws" }},
		{"separate region and cloud", func(c *Config) { c.Region = "us-east-1.aws" }},
		{"organization and account", func(c *Config) { c.Account = "org-acct" }},
		{"PrivateLink locator", func(c *Config) { c.Account = "xy12345.us-east-1.privatelink" }},
		{"PrivateLink organization and account", func(c *Config) { c.Account = "org-acct.privatelink" }},
		{"global", func(c *Config) { c.Account = "org-replica.global" }},
		{"global with multiple dashes", func(c *Config) { c.Account = "org-team-acct-replica.global" }},
		{"global with explicit host", func(c *Config) {
			c.Account, c.Host = "org-team-acct-replica", "org-replica.global.snowflakecomputing.com"
		}},
		{"global with explicit host and two dashes", func(c *Config) {
			c.Account, c.Host = "org-team-replica", "org-replica.global.snowflakecomputing.com"
		}},
		{"global error with explicit host", func(c *Config) {
			c.Account, c.Host = " -acct-replica", "org-replica.global.snowflakecomputing.com"
		}},
		{"global error at connect", func(c *Config) { c.Account = " -acct-replica.global" }},
		{"China", func(c *Config) { c.Account = "acct.cn-northwest-1.aws" }},
		{"China with separate mixed-case region", func(c *Config) { c.Region = "CN-northwest-1.aws" }},
		{"empty account with explicit host", func(c *Config) {
			c.Account, c.Host = "", "org-acct.privatelink.snowflakecomputing.com"
		}},
		{"blank account with explicit host", func(c *Config) {
			c.Account, c.Host = "  ", "my_acct.privatelink.snowflakecomputing.com."
		}},
		{"empty account with IPv4 host", func(c *Config) { c.Account, c.Host = "", "192.0.2.1" }},
		{"host and port override", func(c *Config) {
			c.Account, c.Host, c.Port, c.Protocol = "acct.us-east-1", "192.0.2.1", 8443, "https"
		}},
		{"empty account without host", func(c *Config) { c.Account = "" }},
		{"blank account without host", func(c *Config) { c.Account = "  " }},
		{"lowercase default region in account", func(c *Config) { c.Account = "acct.us-west-2" }},
		{"uppercase default region in account", func(c *Config) { c.Account = "acct.US-WEST-2" }},
		{"lowercase separate default region", func(c *Config) { c.Region = "us-west-2" }},
		{"uppercase separate default region", func(c *Config) { c.Region = "US-WEST-2" }},
		{"default region with separate region", func(c *Config) { c.Account, c.Region = "acct.US-WEST-2", "eu-west-1" }},
		{"embedded region with separate default region", func(c *Config) { c.Account, c.Region = "acct.us-east-1", "US-WEST-2" }},
		{"region conflict", func(c *Config) { c.Account, c.Region = "acct.us-east-1", "eu-west-1" }},
		{"region conflict with blank region", func(c *Config) { c.Account, c.Region = "acct.us-east-1", " " }},
		{"space after account dot", func(c *Config) { c.Account = "acct. us-east-1" }},
		{"space before account dot", func(c *Config) { c.Account = "acct .us-east-1" }},
		{"space-only embedded region", func(c *Config) { c.Account = "acct. " }},
		{"padded default region", func(c *Config) { c.Region = " US-WEST-2 " }},
		{"padded China region", func(c *Config) { c.Region = " cn-northwest-1.aws " }},
		{"full domain in account", func(c *Config) { c.Account = "acct.snowflakecomputing.com" }},
		{"invalid account", func(c *Config) { c.Account = "acct?" }},
		{"invalid region", func(c *Config) { c.Region = "us-east-1&" }},
		{"unsupported protocol", func(c *Config) { c.Protocol = "http" }},
		{"IPv6 host", func(c *Config) { c.Host = "2001:db8::1" }},
		{"object name decoding", func(c *Config) {
			c.DBName, c.Schema, c.Role, c.Warehouse = "A+B%2BC", "A+B%25C", "A%2BB+C", "A%20B+C"
		}},
		{"malformed database escape", func(c *Config) { c.DBName = "A%B" }},
		{"malformed schema escape", func(c *Config) { c.Schema = "A%B" }},
		{"malformed role escape", func(c *Config) { c.Role = "A%B" }},
		{"malformed warehouse escape", func(c *Config) { c.Warehouse = "A%B" }},
		{"fractional login timeout", func(c *Config) { c.LoginTimeout = 1500 * time.Millisecond }},
		{"sub-second login timeout", func(c *Config) { c.LoginTimeout = 500 * time.Millisecond }},
		{"negative fractional login timeout", func(c *Config) { c.LoginTimeout = -1500 * time.Millisecond }},
		{"password and escaped credentials", func(c *Config) { c.User, c.Password = "synthetic+user%25", "synthetic:+%25" }},
		{"empty username", func(c *Config) { c.User = " \t" }},
		{"empty password", func(c *Config) { c.Password = " \t" }},
		{"unencrypted key pair", func(c *Config) { c.UseKeyPairAuth, c.PrivateKey, c.Password = true, plainKey, "" }},
		{"encrypted key pair takes precedence", func(c *Config) {
			c.UseKeyPairAuth, c.UseOAuth, c.EnableMFACaching = true, true, true
			c.PrivateKey, c.PrivateKeyPassphrase, c.OAuthToken = encryptedKey, passphrase, "synthetic token"
		}},
		{"key pair missing username", func(c *Config) { c.UseKeyPairAuth, c.PrivateKey, c.User = true, plainKey, "" }},
		{"key pair invalid PEM before region conflict", func(c *Config) {
			c.UseKeyPairAuth, c.PrivateKey = true, "invalid PEM"
			c.Account, c.Region = "acct.us-east-1", "eu-west-1"
		}},
		{"key pair wrong passphrase", func(c *Config) {
			c.UseKeyPairAuth, c.PrivateKey, c.PrivateKeyPassphrase = true, encryptedKey, "wrong fixture passphrase"
		}},
		{"OAuth takes precedence over MFA", func(c *Config) {
			c.UseOAuth, c.EnableMFACaching = true, true
			c.OAuthToken, c.User, c.Password = "synthetic+token%25", "", ""
		}},
		{"OAuth with empty token", func(c *Config) { c.UseOAuth, c.User, c.Password = true, "", "" }},
		{"MFA caching", func(c *Config) { c.EnableMFACaching = true }},
		{"MFA with separate passcode", func(c *Config) { c.EnableMFACaching, c.Passcode = true, "synthetic+%25" }},
		{"MFA with passcode in password", func(c *Config) { c.EnableMFACaching, c.PasscodeInPassword = true, true }},
		{"MFA missing password", func(c *Config) { c.EnableMFACaching, c.Password = true, "" }},
		{"password passcode", func(c *Config) { c.Passcode = "synthetic passcode" }},
		{"password with passcode in password", func(c *Config) { c.PasscodeInPassword = true }},
		{"session parameters and custom application", func(c *Config) {
			c.KeepSessionAlive, c.QueryTag, c.Application = true, "fixture+%25 ?&", "Fixture+%25"
		}},
		{"blank application", func(c *Config) { c.Application = " " }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := Config{Account: "acct", User: "synthetic user", Password: "synthetic password"}
			tc.configure(&config)

			old, oldErr := legacyConnectorConfig(config)
			typed, typedErr := config.connectorConfig()
			checkNewDB(t, config, oldErr)
			if compareParityErrors(t, "construction", oldErr, typedErr) {
				return
			}
			// Match login-account normalization before database/sql opens its first connection.
			require.Equal(t, old.Account, typed.Account)

			old, oldErr = effectiveConnectorConfig(t, old)
			typed, typedErr = effectiveConnectorConfig(t, typed)
			if compareParityErrors(t, "first connect", oldErr, typedErr) {
				return
			}
			require.Empty(t, connectorConfigDifferences(old, typed))
		})
	}
}

func TestConnectorConfigOwnsParams(t *testing.T) {
	config := Config{Account: "acct", User: "synthetic user", Password: "synthetic password", KeepSessionAlive: true, QueryTag: "fixture"}
	first, err := config.connectorConfig()
	require.NoError(t, err)
	second, err := config.connectorConfig()
	require.NoError(t, err)
	*first.Params["query_tag"] = "updated"
	*first.Params["client_session_keep_alive"] = "false"
	delete(first.Params, "query_tag")
	require.Equal(t, "fixture", *second.Params["query_tag"])
	require.Equal(t, "true", *second.Params["client_session_keep_alive"])
}

func parityPEM(t *testing.T, key *rsa.PrivateKey, kind string, passphrase []byte) string {
	t.Helper()
	der, err := pkcs8.MarshalPrivateKey(key, passphrase, nil)
	require.NoError(t, err)
	return string(pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}))
}

func legacyConnectorConfig(config Config) (*gosnowflake.Config, error) {
	dsn, err := config.ConnectionString()
	if err != nil {
		return nil, err
	}
	return gosnowflake.ParseDSN(dsn)
}

func checkNewDB(t *testing.T, config Config, wantErr error) {
	t.Helper()
	// Config.Parse resolves valid explicit hostnames. The configuration comparison
	// covers that part after Parse, using synthetic hostnames without a DNS lookup.
	if validSnowflakeHost(config.Host) && config.Host != "" && config.Host != "192.0.2.1" {
		return
	}
	body, err := json.Marshal(config)
	require.NoError(t, err)
	db, err := NewDB(body)
	if compareParityErrors(t, "NewDB", wantErr, err) {
		require.Nil(t, db)
		return
	}
	require.NoError(t, db.Close())
}

var errConfigCaptured = errors.New("driver config captured without opening a connection")

type configCapturingDriver struct {
	config gosnowflake.Config
}

func (*configCapturingDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("unexpected driver.Open call")
}

func (d *configCapturingDriver) OpenWithConfig(_ context.Context, config gosnowflake.Config) (driver.Conn, error) {
	d.config = config
	return nil, errConfigCaptured
}

func effectiveConnectorConfig(t *testing.T, config *gosnowflake.Config) (*gosnowflake.Config, error) {
	t.Helper()
	capture := &configCapturingDriver{}
	_, err := gosnowflake.NewConnector(capture, *config).Connect(t.Context())
	if errors.Is(err, errConfigCaptured) {
		return &capture.config, nil
	}
	return nil, err
}

// Compare error strings to retain the code and message even when the legacy
// formatter returns an opaque error. Keep values out of failure output.
func compareParityErrors(t *testing.T, stage string, old, typed error) bool {
	t.Helper()
	if old == nil && typed == nil {
		return false
	}
	if old == nil || typed == nil {
		t.Fatalf("%s error timing differs (legacy failed: %t, typed failed: %t)", stage, old != nil, typed != nil)
	}
	require.Equal(t, reflect.TypeOf(old), reflect.TypeOf(typed), stage+" error type")
	require.True(t, old.Error() == typed.Error(), stage+" error number or message differs")
	return true
}

func connectorConfigDifferences(old, typed *gosnowflake.Config) []string {
	var differences []string
	if (old.PrivateKey == nil) != (typed.PrivateKey == nil) ||
		(old.PrivateKey != nil && !old.PrivateKey.Equal(typed.PrivateKey)) {
		differences = append(differences, "PrivateKey")
	}
	oldValue, typedValue := reflect.ValueOf(old).Elem(), reflect.ValueOf(typed).Elem()
	for i := range oldValue.NumField() {
		field := oldValue.Type().Field(i)
		if field.IsExported() && field.Name != "PrivateKey" &&
			!reflect.DeepEqual(oldValue.Field(i).Interface(), typedValue.Field(i).Interface()) {
			differences = append(differences, field.Name)
		}
	}
	return differences
}
