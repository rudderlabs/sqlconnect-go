package postgres

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/rudderlabs/sqlconnect-go/sqlconnect"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/sshtunnel"
	"github.com/rudderlabs/sqlconnect-go/sqlconnect/internal/util"
)

// Config used to connect to SQL Database
type Config struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	DBName   string `json:"dbname"`
	User     string `json:"user"`
	Password string `json:"password"`
	SSLMode  string `json:"sslmode"`

	TunnelInfo *sshtunnel.Config `json:"tunnel_info,omitempty"`

	// SkipHostValidation is used to skip host validation during tests
	SkipHostValidation bool `json:"skipHostValidation"`
	UseLegacyMappings  bool `json:"useLegacyMappings"`
}

func (c Config) ConnectionString() string {
	return c.connectionString(sqlconnect.PostgresTimeouts{})
}

func (c Config) connectionString(limits sqlconnect.PostgresTimeouts) string {
	if c.Port == 0 {
		c.Port = 5432
	}
	sslMode := "disable"
	if c.SSLMode != "" {
		sslMode = c.SSLMode
	}
	dsn := url.URL{
		Scheme: DatabaseType,
		User:   url.UserPassword(c.User, c.Password),
		Host:   fmt.Sprintf("%s:%d", c.Host, c.Port),
		Path:   c.DBName,
	}
	values := dsn.Query()
	values.Set("sslmode", sslMode)
	if limits.Connect > 0 {
		values.Set("connect_timeout", strconv.FormatInt(int64(limits.Connect/time.Second), 10))
	}
	if limits.Lock > 0 {
		values.Set("lock_timeout", strconv.FormatInt(limits.Lock.Milliseconds(), 10))
	}
	if limits.Statement > 0 {
		values.Set("statement_timeout", strconv.FormatInt(limits.Statement.Milliseconds(), 10))
	}
	dsn.RawQuery = values.Encode()
	return dsn.String()
}

func (c *Config) Parse(input json.RawMessage) error {
	err := json.Unmarshal(input, c)
	if err != nil {
		return err
	}
	if c.TunnelInfo == nil { // if tunnel info is not provided as a separate json object, try to parse it from the input
		if c.TunnelInfo, err = sshtunnel.ParseInlineConfig(input); err != nil {
			return err
		}
	}
	// SkipHostValidation used to bypass validation entirely. It now only
	// permits loopback, which is all a container-backed test needs —
	// link-local, private and unspecified addresses stay rejected whether or
	// not it is set.
	if err := util.ValidateHost(c.Host, util.AllowLoopback(c.SkipHostValidation)); err != nil {
		return err
	}
	return sshtunnel.ValidateHost(c.TunnelInfo, util.AllowLoopback(c.SkipHostValidation))
}
