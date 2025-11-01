package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	_ "net/http/pprof"
	"time"
)

const query = `from(bucket: "sensor")
  |> range(start: 2025-01-01T00:00:00Z)
  |> filter(fn: (r) => r["_measurement"] == "telemetry")
  |> filter(fn: (r) => r["_field"] == "floatValue")
  |> filter(fn: (r) => r["device"] == "v1-main-bmv")
  |> filter(fn: (r) => r["field"] == "Power")`

func main() {
	pprof()

	ctx := context.Background()

	ic := influxClient()
	defer ic.Close()
	ia := ic.QueryAPI(influxOrg())

	db := newPsqlDB()
	defer db.Close(ctx)

	result, err := ia.Query(ctx, query)
	if err != nil {
		fmt.Printf("query error: %v", err)
		return
	}
	defer result.Close()

	fmt.Printf("query ok, reading results:\n")

	stats := NewStats()
	defer stats.Close()
	for result.Next() {
		r := result.Record()
		t := r.ValueByKey("_time").(time.Time)
		device := r.ValueByKey("device").(string)
		field := r.ValueByKey("field").(string)
		value, ok := r.ValueByKey("_value").(float64)
		if !ok {
			fmt.Printf("invalid value type for _value: %T\n", r.ValueByKey("_value"))
		}

		db.WritePoint(ctx, t, device, field, value)

		stats.Add(1)
	}
	if result.Err() != nil {
		fmt.Printf("Query error: %s\n", result.Err().Error())
	}
}

func pprof() {
	go func() {
		log.Println(http.ListenAndServe("localhost:6060", nil))
	}()
}
