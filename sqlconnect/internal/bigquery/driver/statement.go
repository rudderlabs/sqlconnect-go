package driver

import (
	"context"
	"database/sql/driver"
	"regexp"
	"strings"

	"cloud.google.com/go/bigquery"
	"github.com/samber/lo"
	"github.com/sirupsen/logrus"
)

var namedParamsRegexp = regexp.MustCompile(`@[\w]+`)

type bigQueryStatement struct {
	connection *bigQueryConnection
	query      string
}

func (statement bigQueryStatement) Close() error {
	return nil
}

func (statement bigQueryStatement) NumInput() int {
	params := strings.Count(statement.query, "?")
	if params > 0 {
		return params
	}
	uniqueMatches := lo.Uniq(namedParamsRegexp.FindAllString(statement.query, -1))
	return len(uniqueMatches)
}

func (bigQueryStatement) CheckNamedValue(*driver.NamedValue) error {
	return nil
}

func (statement *bigQueryStatement) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	query, err := statement.buildQuery(convertParameters(args))
	if err != nil {
		return nil, err
	}

	stmtCtx, cancel := statement.connection.statementContext(ctx)
	defer cancel()

	var result *bigQueryResult
	err = statement.executeWithRetry(stmtCtx, func() error {
		rowIterator, execErr := query.Read(stmtCtx)
		if execErr != nil {
			return execErr
		}
		result = &bigQueryResult{rowIterator}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return result, nil
}

func (statement *bigQueryStatement) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	query, err := statement.buildQuery(convertParameters(args))
	if err != nil {
		return nil, err
	}

	stmtCtx, cancel := statement.connection.statementContext(ctx)
	var rows *bigQueryRows
	defer func() {
		if rows == nil {
			cancel()
		}
	}()

	err = statement.executeWithRetry(stmtCtx, func() error {
		rowIterator, execErr := query.Read(stmtCtx)
		if execErr != nil {
			return execErr
		}
		rows = &bigQueryRows{
			source: createSourceFromRowIterator(rowIterator),
			ctx:    stmtCtx,
			cancel: cancel,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	return rows, nil
}

// executeWithRetry uses the default attempt cap unless the statement has an
// explicit maxRetryDuration. A caller deadline still applies in either case.
func (statement *bigQueryStatement) executeWithRetry(ctx context.Context, fn func() error) error {
	opts := DefaultRetryOptions()
	if config := statement.connection.retryConfig; config != nil && config.MaxRetryDuration != nil {
		opts.MaxAttempts = 0
	}
	return ExecuteWithRetry(ctx, opts, fn)
}

func (statement bigQueryStatement) Exec(args []driver.Value) (driver.Result, error) {
	return nil, driver.ErrSkip
}

func (statement bigQueryStatement) Query(args []driver.Value) (driver.Rows, error) {
	return nil, driver.ErrSkip
}

func (statement bigQueryStatement) buildQuery(args []driver.Value) (*bigquery.Query, error) {
	query, err := statement.connection.query(statement.query)
	if err != nil {
		return nil, err
	}
	query.Parameters, err = statement.buildParameters(args)
	if err != nil {
		return nil, err
	}

	return query, err
}

func (statement bigQueryStatement) buildParameters(args []driver.Value) ([]bigquery.QueryParameter, error) { // nolint: unparam
	if args == nil {
		return nil, nil
	}

	var parameters []bigquery.QueryParameter
	for _, arg := range args {
		parameters = buildParameter(arg, parameters)
	}
	return parameters, nil
}

func buildParameter(arg driver.Value, parameters []bigquery.QueryParameter) []bigquery.QueryParameter {
	namedValue, ok := arg.(driver.NamedValue)
	if ok {
		return buildParameterFromNamedValue(namedValue, parameters)
	}

	logrus.Debugf("-param:%s", arg)

	return append(parameters, bigquery.QueryParameter{
		Value: arg,
	})
}

func buildParameterFromNamedValue(namedValue driver.NamedValue, parameters []bigquery.QueryParameter) []bigquery.QueryParameter {
	if namedValue.Name == "" {
		return append(parameters, bigquery.QueryParameter{
			Value: namedValue.Value,
		})
	} else {
		return append(parameters, bigquery.QueryParameter{
			Name:  namedValue.Name,
			Value: namedValue.Value,
		})
	}
}

func convertParameters(args []driver.NamedValue) []driver.Value {
	var values []driver.Value
	for _, arg := range args {
		values = append(values, arg)
	}
	return values
}
