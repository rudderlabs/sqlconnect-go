package snowflake

import (
	"crypto/rsa"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/snowflakedb/gosnowflake/v2"
	"github.com/youmark/pkcs8"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

type Config struct {
	Account   string `json:"account"`
	Warehouse string `json:"warehouse"`
	DBName    string `json:"dbname"`
	User      string `json:"user"`
	Schema    string `json:"schema"`
	Role      string `json:"role"`
	Region    string `json:"region"`

	Protocol string `json:"protocol"` // http or https (optional)
	Host     string `json:"host"`     // hostname (optional)
	Port     int    `json:"port"`     // port (optional)

	Password string `json:"password"`

	UseKeyPairAuth       bool   `json:"useKeyPairAuth"`
	PrivateKey           string `json:"privateKey"`
	PrivateKeyPassphrase string `json:"privateKeyPassphrase"`

	UseOAuth   bool   `json:"useOAuth"`
	OAuthToken string `json:"oauthToken"`

	Application string `json:"application"`

	LoginTimeout time.Duration `json:"loginTimeout"` // default: 5m

	KeepSessionAlive  bool   `json:"keepSessionAlive"`
	UseLegacyMappings bool   `json:"useLegacyMappings"`
	QueryTag          string `json:"queryTag"`

	EnableMFACaching   bool   `json:"enableMFACaching"`
	Passcode           string `json:"passcode"`
	PasscodeInPassword bool   `json:"passcodeInPassword"`
}

var (
	accountRegionPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$`)
	hostLabelPattern     = regexp.MustCompile(`^[A-Za-z0-9_]([A-Za-z0-9_-]{0,61}[A-Za-z0-9_])?$`)
)

// validSnowflakeHost reports whether host is empty (driver-derived), a
// canonical IPv4 address, or an ASCII DNS-style name with an optional final
// root dot. Underscores are allowed in labels for PrivateLink hosts.
func validSnowflakeHost(host string) bool {
	if host == "" {
		return true
	}
	if strings.Trim(host, "0123456789.") == "" {
		addr, err := netip.ParseAddr(host)
		return err == nil && addr.Is4()
	}

	name := strings.TrimSuffix(host, ".")
	if len(name) > 253 {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if !hostLabelPattern.MatchString(label) {
			return false
		}
	}
	return true
}

// validateConnectionFields rejects values that could downgrade the connection
// or inject driver parameters into the DSN. The protocol check comes first so
// its error takes precedence. Identifier errors name the field only, never
// the value.
func (c Config) validateConnectionFields() error {
	// The driver treats any protocol other than https as a downgrade request
	// and honours it, which would put credentials and query results on the
	// wire in cleartext. It is caller-supplied, so constrain it here.
	if c.Protocol != "" && c.Protocol != "https" {
		return fmt.Errorf("unsupported protocol %q: only https is supported", c.Protocol)
	}
	valid := func(value string) bool {
		value = strings.Trim(value, " ")
		return value == "" || accountRegionPattern.MatchString(value)
	}

	// gosnowflake.DSN splits account.region before validating either part.
	// Keep its tolerance for ASCII space at the boundaries of those parts.
	account, embeddedRegion, _ := strings.Cut(c.Account, ".")
	if account == "" || embeddedRegion == "" {
		account, embeddedRegion = c.Account, ""
	}
	if !valid(account) || !valid(embeddedRegion) {
		return errors.New("invalid snowflake account identifier")
	}
	if !valid(c.Region) {
		return errors.New("invalid snowflake region identifier")
	}
	if !validSnowflakeHost(c.Host) {
		return errors.New("invalid snowflake host")
	}
	return nil
}

func (c Config) ConnectionString() (dsn string, err error) {
	sc, err := c.driverConfig()
	if err != nil {
		return "", err
	}
	dsn, err = gosnowflake.DSN(sc)
	if err != nil {
		err = fmt.Errorf("creating dsn: %v", err)
	}
	return dsn, err
}

func (c Config) driverConfig() (*gosnowflake.Config, error) {
	if err := c.validateConnectionFields(); err != nil {
		return nil, err
	}

	sc := &gosnowflake.Config{
		Authenticator:      gosnowflake.AuthTypeSnowflake,
		User:               c.User,
		Password:           c.Password,
		Account:            c.Account,
		Database:           c.DBName,
		Warehouse:          c.Warehouse,
		Schema:             c.Schema,
		Role:               c.Role,
		Region:             c.Region,
		Protocol:           c.Protocol,
		Host:               c.Host,
		Port:               c.Port,
		Application:        c.Application,
		LoginTimeout:       c.LoginTimeout, //nolint:staticcheck // SA1019: deprecated in v2 pending timeout reorganization; still bounds auth retries
		Params:             make(map[string]*string),
		PasscodeInPassword: c.PasscodeInPassword,
		Passcode:           c.Passcode,
	}

	if c.UseKeyPairAuth {
		sc.Authenticator = gosnowflake.AuthTypeJwt
		privateKey, err := c.ParsePrivateKey()
		if err != nil {
			return nil, fmt.Errorf("parsing private key: %w", err)
		}
		sc.PrivateKey = privateKey
	} else if c.UseOAuth {
		sc.Authenticator = gosnowflake.AuthTypeOAuth
		sc.Token = c.OAuthToken
	} else if c.EnableMFACaching {
		sc.Authenticator = gosnowflake.AuthTypeUsernamePasswordMFA
	}

	if c.KeepSessionAlive {
		valueTrue := "true"
		sc.Params["client_session_keep_alive"] = &valueTrue
	}

	if c.QueryTag != "" {
		sc.Params["query_tag"] = &c.QueryTag
	}
	return sc, nil
}

func (c Config) connectorConfig() (*gosnowflake.Config, error) {
	// The DSN stored whole seconds. The connector applies the driver's default
	// login timeout when the truncated duration is zero.
	c.LoginTimeout = c.LoginTimeout.Truncate(time.Second)
	sc, err := c.driverConfig()
	if err != nil {
		return nil, err
	}
	if err := normalizeConnectorEndpoint(sc); err != nil {
		return nil, err
	}

	// The formatter escaped these names once and ParseDSN decoded them twice.
	// Keep the extra decode and surface malformed escapes during NewDB.
	for _, name := range []*string{&sc.Database, &sc.Schema, &sc.Role, &sc.Warehouse} {
		value, err := url.QueryUnescape(*name)
		if err != nil {
			return nil, err
		}
		*name = value
	}
	return sc, nil
}

// normalizeConnectorEndpoint reproduces the DSN formatter's and parser's
// endpoint and credential checks. Connector.Connect supplies driver defaults.
func normalizeConnectorEndpoint(sc *gosnowflake.Config) error {
	account, region, host := sc.Account, sc.Region, sc.Host
	if strings.EqualFold(region, "us-west-2") {
		region = ""
	}
	if locator, embedded, _ := strings.Cut(account, "."); locator != "" && embedded != "" {
		account = locator
		if !strings.EqualFold(embedded, "us-west-2") {
			if region != "" {
				return legacyDSNError(gosnowflake.ErrCodeRegionOverlap, "two regions specified")
			}
			region = embedded
		}
	}

	explicitHost := host != ""
	if !explicitHost {
		host = account
		if region != "" {
			host += "." + region
		}
		// The formatter chose the domain from the region before trimming it.
		if strings.HasPrefix(strings.ToLower(region), "cn-") {
			host += ".snowflakecomputing.cn"
		} else {
			host += ".snowflakecomputing.com"
		}
	}

	account = normalizeLoginAccount(account, host)
	switch {
	case strings.Trim(account, " ") == "":
		return legacyDSNError(gosnowflake.ErrCodeEmptyAccountCode, "account is empty")
	case sc.Authenticator != gosnowflake.AuthTypeOAuth && strings.TrimSpace(sc.User) == "":
		return legacyDSNError(gosnowflake.ErrCodeEmptyUsernameCode, "user is empty")
	case sc.Authenticator != gosnowflake.AuthTypeOAuth && sc.Authenticator != gosnowflake.AuthTypeJwt && strings.TrimSpace(sc.Password) == "":
		return legacyDSNError(gosnowflake.ErrCodeEmptyPasswordCode, "password is empty")
	}

	// Only explicit hosts carried an account parameter. ParseDSN inferred it
	// again for a derived host. Its .global rewrite also ran for explicit hosts.
	if !explicitHost {
		account = ""
	}
	account = normalizeLoginAccount(account, host)
	if strings.Trim(account, " ") == "" {
		return &gosnowflake.SnowflakeError{Number: gosnowflake.ErrCodeEmptyAccountCode, Message: "account is empty"}
	}

	sc.Account = account
	sc.Region = strings.Trim(region, " ")
	sc.Host = host
	return nil
}

func normalizeLoginAccount(account, host string) string {
	lowerHost := strings.ToLower(host)
	if strings.TrimSpace(account) == "" && strings.Contains(lowerHost, ".snowflakecomputing.") {
		if dot := strings.IndexByte(host, '.'); dot > 0 {
			account = host[:dot]
		}
	}
	if dash := strings.LastIndexByte(account, '-'); dash > 0 && strings.Contains(lowerHost, ".global.") {
		account = account[:dash]
	}
	return account
}

func legacyDSNError(code int, message string) error {
	// ConnectionString exposed formatter errors as text, with no unwrap target.
	return fmt.Errorf("creating dsn: %06d: %s", code, message)
}

func (c *Config) Parse(configJSON json.RawMessage) error {
	if err := json.Unmarshal(configJSON, c); err != nil {
		return err
	}
	if err := c.validateConnectionFields(); err != nil {
		return err
	}
	// Host is optional for Snowflake — the driver derives it from Account when
	// it is empty — so only validate what was actually supplied.
	if c.Host != "" {
		return util.ValidateHost(c.Host)
	}
	return nil
}

func (c *Config) ParsePrivateKey() (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(normalisePem(c.PrivateKey)))
	if block == nil {
		return nil, errors.New("decoding private key failed")
	}

	var opts [][]byte
	if len(c.PrivateKeyPassphrase) > 0 {
		opts = append(opts, []byte(c.PrivateKeyPassphrase))
	}

	rsaPrivateKey, err := pkcs8.ParsePKCS8PrivateKeyRSA(block.Bytes, opts...)
	if err != nil {
		return nil, fmt.Errorf("parsing private key: %w", err)
	}
	return rsaPrivateKey, nil
}

// normalisePem formats the content of certificates and keys by adding necessary newlines around specific markers.
func normalisePem(content string) string {
	// Remove all existing newline characters and replace them with a space
	formattedContent := strings.ReplaceAll(content, "\n", " ")

	// Add a newline after specific BEGIN markers
	formattedContent = strings.Replace(formattedContent, "-----BEGIN CERTIFICATE-----", "-----BEGIN CERTIFICATE-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----BEGIN RSA PRIVATE KEY-----", "-----BEGIN RSA PRIVATE KEY-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----BEGIN ENCRYPTED PRIVATE KEY-----", "-----BEGIN ENCRYPTED PRIVATE KEY-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----BEGIN PRIVATE KEY-----", "-----BEGIN PRIVATE KEY-----\n", 1)

	// Add a newline before and after specific END markers
	formattedContent = strings.Replace(formattedContent, "-----END CERTIFICATE-----", "\n-----END CERTIFICATE-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----END RSA PRIVATE KEY-----", "\n-----END RSA PRIVATE KEY-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----END ENCRYPTED PRIVATE KEY-----", "\n-----END ENCRYPTED PRIVATE KEY-----\n", 1)
	formattedContent = strings.Replace(formattedContent, "-----END PRIVATE KEY-----", "\n-----END PRIVATE KEY-----\n", 1)

	return formattedContent
}
