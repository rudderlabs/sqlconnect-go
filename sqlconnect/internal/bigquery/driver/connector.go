package driver

import (
	"context"
	"database/sql/driver"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/option"
)

// RetryConfig carries opt-in retry configuration for BigQuery operations.
type RetryConfig struct {
	MaxRetryDuration *time.Duration
}

func NewConnector(projectID string, opts ...option.ClientOption) driver.Connector {
	return NewConnectorWithRetry(projectID, nil, opts...)
}

func NewConnectorWithRetry(projectID string, retryConfig *RetryConfig, opts ...option.ClientOption) driver.Connector {
	return &bigQueryConnector{
		projectID:   projectID,
		opts:        opts,
		retryConfig: retryConfig,
	}
}

type bigQueryConnector struct {
	projectID   string
	opts        []option.ClientOption
	retryConfig *RetryConfig
}

func (c *bigQueryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	client, err := bigquery.NewClient(ctx, c.projectID, c.opts...)
	if err != nil {
		return nil, err
	}

	return &bigQueryConnection{
		ctx:         ctx,
		client:      client,
		retryConfig: c.retryConfig,
	}, nil
}

// Driver returns the underlying Driver of the Connector,
// mainly to maintain compatibility with the Driver method
// on sql.DB.
func (c *bigQueryConnector) Driver() driver.Driver {
	return &bigQueryDriver{}
}
