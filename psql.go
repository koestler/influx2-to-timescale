package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

const batchSize = 2 << 14

type psqlDB struct {
	conn  *pgx.Conn
	close func()

	batch []row
}

type row struct {
	time   time.Time
	device string
	field  string
	value  float64
}

func newPsqlDB() *psqlDB {
	ctx, cancel := context.WithCancel(context.Background())

	conn, err := pgx.Connect(ctx, psqlConnString())
	if err != nil {
		panic(err)
	}

	fmt.Printf("batch size: %d\n", batchSize)

	d := &psqlDB{
		conn:  conn,
		close: cancel,
		batch: make([]row, 0, batchSize),
	}

	d.initSchema(ctx)

	return d
}

func (d *psqlDB) Close(ctx context.Context) {
	d.sendBatch(ctx)

	d.close()
}

func (d *psqlDB) WritePoint(ctx context.Context, t time.Time, device string, field string, value float64) {
	d.batch = append(d.batch, row{
		time:   t,
		device: device,
		field:  field,
		value:  value,
	})
	if len(d.batch) >= batchSize {
		d.sendBatch(ctx)
	}
}

func (d *psqlDB) sendBatch(ctx context.Context) {
	if len(d.batch) == 0 {
		return
	}

	_, err := d.conn.CopyFrom(
		ctx,
		pgx.Identifier{"telemetry"},
		[]string{"time", "device", "field", "value"},
		pgx.CopyFromSlice(len(d.batch), func(i int) ([]interface{}, error) {
			r := d.batch[i]
			return []interface{}{r.time, r.device, r.field, r.value}, nil
		}),
	)
	d.batch = d.batch[:0]
	if err != nil {
		panic("psql copy from error: " + err.Error())
	}
}

func psqlConnString() string {
	s := os.Getenv("PSQL_CONN_STRING")
	if s == "" {
		panic("PSQL_CONN_STRING environment variable not set")
	}
	return s
}

const schema = `
CREATE TABLE telemetry (
    time TIMESTAMPTZ NOT NULL,
    device TEXT NOT NULL,
    field TEXT NOT NULL,
    value DOUBLE PRECISION NOT NULL
) WITH (
  tsdb.hypertable,
  tsdb.partition_column='time',
  tsdb.segmentby='device, field',
  tsdb.orderby='time DESC'
);
`

func (d *psqlDB) initSchema(ctx context.Context) {
	var exists bool
	err := d.conn.QueryRow(ctx, `
  SELECT EXISTS (
    SELECT 1 FROM information_schema.tables 
    WHERE table_schema = 'public' AND table_name = 'telemetry'
  )
`).Scan(&exists)
	if err != nil {
		panic("psql check table exists error: " + err.Error())
	}
	if exists {
		fmt.Println("psql schema exists already")
		return
	}

	_, err = d.conn.Exec(ctx, schema)
	if err != nil {
		panic("psql init schema error: " + err.Error())
	}
	fmt.Println("psql schema created")
}
