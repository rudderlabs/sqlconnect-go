package driver

import (
	"context"
	"database/sql/driver"
	"io"

	"google.golang.org/api/iterator"
)

type bigQueryRows struct {
	source bigQuerySource
	schema bigQuerySchema
	ctx    context.Context
	cancel context.CancelFunc
}

func (rows *bigQueryRows) ensureSchema() {
	if rows.schema == nil {
		rows.schema = rows.source.GetSchema()
	}
}

func (rows *bigQueryRows) Columns() []string {
	rows.ensureSchema()
	return rows.schema.ColumnNames()
}

func (rows *bigQueryRows) Close() error {
	if rows.cancel != nil {
		rows.cancel()
	}
	return nil
}

func (rows *bigQueryRows) Next(dest []driver.Value) error {
	rows.ensureSchema()

	// Honor the statement context even when the upstream iterator has cached
	// rows from the initial response.
	if err := rows.ctx.Err(); err != nil {
		return err
	}

	values, err := rows.source.Next()
	if err == iterator.Done {
		if rows.cancel != nil {
			rows.cancel()
		}
		return io.EOF
	}

	if err != nil {
		if rows.cancel != nil {
			rows.cancel()
		}
		return err
	}

	length := len(values)
	for i := range dest {
		if i < length {
			dest[i], err = rows.schema.ConvertColumnValue(i, values[i])
			if err != nil {
				return err
			}
		}
	}

	return nil
}

func (rows *bigQueryRows) ColumnTypeDatabaseTypeName(index int) string {
	rows.ensureSchema()
	return rows.schema.ColumnTypeDatabaseTypeName(index)
}
