package sqlconnect

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"syscall"
	"time"

	"golang.org/x/oauth2"
)

var (
	errNilBigQueryTokenSource = errors.New("bigquery token source is nil")
	errNilDBOption            = errors.New("database option is nil")
	errNilDialControl         = errors.New("dial control is nil")
)

// NewDB creates a new database client for the provided name. It returns an error
// if options are supplied for a factory that does not support them.
func NewDB(name string, credentialsJSON json.RawMessage, opts ...DBOption) (DB, error) {
	factoryOptions := dbOptions{}
	for _, opt := range opts {
		if opt == nil {
			return nil, errNilDBOption
		}
		if err := opt.apply(name, &factoryOptions); err != nil {
			return nil, err
		}
	}

	if factory, ok := dbFactoriesWithOptions[name]; ok {
		return factory(credentialsJSON, DBFactoryOptions(factoryOptions))
	}

	factory, ok := dbfactories[name]
	if !ok {
		return nil, fmt.Errorf("unknown client factory: %s", name)
	}
	if len(opts) > 0 {
		return nil, fmt.Errorf("client factory %s does not support options", name)
	}
	return factory(credentialsJSON)
}

// DBOption configures database client construction.
type DBOption interface {
	apply(string, *dbOptions) error
}

type dbOptions struct {
	bigQueryTokenSource oauth2.TokenSource
	connectTimeout      time.Duration
	dialControl         DialControl
}

// WithConnectTimeout bounds Postgres connection startup in whole seconds.
// A positive timeout wraps the pq connection so InTransaction can interrupt
// a stalled socket on cancellation. Zero keeps the native driver connection.
func WithConnectTimeout(d time.Duration) DBOption { return connectTimeout(d) }

type connectTimeout time.Duration

func (d connectTimeout) apply(name string, opts *dbOptions) error {
	if name != "postgres" {
		return fmt.Errorf("connect timeout not supported for %s: %w", name, ErrNotSupported)
	}
	opts.connectTimeout = time.Duration(d)
	return nil
}

type withBigQueryTokenSource struct {
	tokenSource oauth2.TokenSource
}

func (o withBigQueryTokenSource) apply(name string, opts *dbOptions) error {
	if isNil(o.tokenSource) {
		return errNilBigQueryTokenSource
	}
	if name != "bigquery" {
		return fmt.Errorf("bigquery token source is only supported for bigquery, not %s", name)
	}
	opts.bigQueryTokenSource = o.tokenSource
	return nil
}

// WithBigQueryTokenSource configures BigQuery clients to authenticate with the
// provided OAuth2 token source instead of service account JSON credentials. The
// database config must then carry no credentials: NewDB returns an error rather
// than silently discarding a configured key. The token source must be safe for
// concurrent use, cache tokens (for example with oauth2.ReuseTokenSource), and
// provide tokens with BigQuery scopes. Nil and typed-nil token sources are rejected.
func WithBigQueryTokenSource(tokenSource oauth2.TokenSource) DBOption {
	return withBigQueryTokenSource{tokenSource: tokenSource}
}

type withDialControl struct {
	control DialControl
}

func (o withDialControl) apply(name string, opts *dbOptions) error {
	if o.control == nil {
		return errNilDialControl
	}
	if name != "databricks" && name != "fabric" {
		return fmt.Errorf("dial control is only supported for databricks and fabric, not %s", name)
	}
	opts.dialControl = o.control
	return nil
}

// DialControl is a net.Dialer Control function: a non-nil error refuses the connection.
type DialControl func(network, address string, c syscall.RawConn) error

// WithDialControl adds control to the egress policy's checks (see
// SetEgressPolicy): a non-nil error refuses the connection and is returned,
// wrapped, by the call that needed it. Databricks clients run it on every IP
// they dial: queries, redirects, CloudFetch downloads and OAuth requests.
// Fabric clients run it on the SQL endpoint's connections only, not on the
// Entra token or Fabric API requests. Nil controls, and Databricks clients with
// an SSH tunnel, whose bastion dials the warehouse, are rejected.
//
// Databricks retries a refused dial like any network error, so the caller may
// get the context's deadline error rather than the control's. Its driver also
// shares one telemetry client between clients of the same host, so telemetry
// requests may run another client's control.
func WithDialControl(control DialControl) DBOption {
	return withDialControl{control: control}
}

// DBFactory creates a database client from its JSON configuration.
type DBFactory func(credentialsJSON json.RawMessage) (DB, error)

// DBFactoryOptions contains options for database factories that support them.
type DBFactoryOptions dbOptions

// ConnectTimeout returns the caller's connection budget.
func (o DBFactoryOptions) ConnectTimeout() time.Duration { return o.connectTimeout }

// BigQueryTokenSource returns the caller-supplied token source for BigQuery, if any.
func (o DBFactoryOptions) BigQueryTokenSource() oauth2.TokenSource {
	return o.bigQueryTokenSource
}

// DialControl returns the caller-supplied dial control, if any.
func (o DBFactoryOptions) DialControl() DialControl {
	return o.dialControl
}

// DBFactoryWithOptions creates a database client with factory options.
type DBFactoryWithOptions func(credentialsJSON json.RawMessage, opts DBFactoryOptions) (DB, error)

var (
	dbfactories            = map[string]DBFactory{}
	dbFactoriesWithOptions = map[string]DBFactoryWithOptions{}
)

// RegisterDBFactory registers a database factory. It replaces any option-aware
// factory previously registered under the same name.
func RegisterDBFactory(name string, factory DBFactory) {
	delete(dbFactoriesWithOptions, name)
	dbfactories[name] = factory
}

// RegisterDBFactoryWithOptions registers a database factory that accepts factory options.
func RegisterDBFactoryWithOptions(name string, factory DBFactoryWithOptions) {
	delete(dbfactories, name)
	dbFactoriesWithOptions[name] = factory
}

func isNil(value any) bool {
	if value == nil {
		return true
	}

	reflectedValue := reflect.ValueOf(value)
	switch reflectedValue.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflectedValue.IsNil()
	default:
		return false
	}
}
