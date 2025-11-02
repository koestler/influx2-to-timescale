package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
)

const batchSize = 2 << 11
const batchChanSize = 16

type psqlDB struct {
	conn      *pgx.Conn
	closeConn func()

	batchNext   []row
	batchSubmit chan []row
	closed      chan struct{}
	deviceIDs   map[string]int
	fieldIDs    map[string]int
}

type row struct {
	time     time.Time
	deviceID int
	fieldID  int
	value    float64
}

func newPsqlDB() *psqlDB {
	ctx, cancel := context.WithCancel(context.Background())

	conn, err := pgx.Connect(ctx, psqlConnString())
	if err != nil {
		panic(err)
	}

	fmt.Printf("batch size: %d\n", batchSize)

	d := &psqlDB{
		conn:        conn,
		closeConn:   cancel,
		batchNext:   make([]row, 0, batchSize),
		batchSubmit: make(chan []row, batchChanSize),
		closed:      make(chan struct{}),
		deviceIDs:   make(map[string]int),
		fieldIDs:    make(map[string]int),
	}

	d.initSchema(ctx)
	go d.submitBatches(ctx)

	return d
}

func (d *psqlDB) Close() {
	fmt.Println("pgsql close")
	d.Flush()
	close(d.batchSubmit)
	<-d.closed
	d.closeConn()
}
func (d *psqlDB) WritePoint(ctx context.Context, t time.Time, device string, field string, value float64) {
	deviceID := d.getDeviceID(ctx, device)
	fieldID := d.getFieldID(ctx, field)

	fmt.Print(".")

	d.batchNext = append(d.batchNext, row{
		time:     t,
		deviceID: deviceID,
		fieldID:  fieldID,
		value:    value,
	})
	if len(d.batchNext) >= batchSize {
		d.Flush()
	}
}

func (d *psqlDB) Flush() {
	d.batchSubmit <- d.batchNext
	d.batchNext = make([]row, 0, batchSize)
}

func (d *psqlDB) submitBatches(ctx context.Context) {
	for batch := range d.batchSubmit {
		d.insertBatch(ctx, batch)
	}
}

func (d *psqlDB) insertBatch(ctx context.Context, batch []row) {
	fmt.Printf("inserting batch %d\n", len(batch))
	n, err := d.conn.CopyFrom(
		ctx,
		pgx.Identifier{"telemetry"},
		[]string{"time", "device_id", "field_id", "value"},
		pgx.CopyFromSlice(len(batch), func(i int) ([]interface{}, error) {
			r := batch[i]
			return []interface{}{r.time, r.deviceID, r.fieldID, r.value}, nil
		}),
	)
	if err != nil {
		fmt.Printf("pgsql err: %s\n", err)
	}
	fmt.Printf("%d rows inserted\n", n)
}

func (d *psqlDB) getDeviceID(ctx context.Context, name string) int {
	if id, ok := d.deviceIDs[name]; ok {
		return id
	}

	var deviceID int
	q := `INSERT INTO device (name) VALUES ($1) ON CONFLICT (name) DO UPDATE SET name=EXCLUDED.name RETURNING device_id`
	err := d.conn.QueryRow(ctx, q, name).Scan(&deviceID)
	if err != nil {
		fmt.Printf("psql getDeviceID error: " + err.Error())
	}
	fmt.Printf("new device: %s -> %d\n", name, deviceID)
	d.deviceIDs[name] = deviceID
	return deviceID
}

func (d *psqlDB) getFieldID(ctx context.Context, name string) int {
	if id, ok := d.fieldIDs[name]; ok {
		return id
	}

	var fieldID int
	q := `INSERT INTO field (name) VALUES ($1) ON CONFLICT (name) DO UPDATE SET name=EXCLUDED.name RETURNING field_id`
	err := d.conn.QueryRow(ctx, q, name).Scan(&fieldID)
	if err != nil {
		fmt.Printf("psql getFieldID error: " + err.Error())
	}
	fmt.Printf("new field: %s -> %d\n", name, fieldID)
	d.fieldIDs[name] = fieldID
	return fieldID
}

func psqlConnString() string {
	s := os.Getenv("PSQL_CONN_STRING")
	if s == "" {
		panic("PSQL_CONN_STRING environment variable not set")
	}
	return s
}

const schema = `
CREATE TABLE device (
  device_id SERIAL PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
);

CREATE TABLE field (
  field_id SERIAL PRIMARY KEY,
  name TEXT NOT NULL UNIQUE
);

CREATE TABLE telemetry (
    time TIMESTAMPTZ NOT NULL,
    device_id INT NOT NULL,
	field_id INT NOT NULL ,
    value DOUBLE PRECISION NOT NULL
) WITH (
  tsdb.hypertable,
  tsdb.partition_column='time',
  tsdb.segmentby='device_id, field_id',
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
		fmt.Printf("psql check table exists error: " + err.Error())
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
