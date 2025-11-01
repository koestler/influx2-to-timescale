package main

import (
	"context"
	"fmt"
)

const query = `from(bucket: "sensor")
  |> range(start: 2025-01-01T00:00:00Z)
  |> filter(fn: (r) => r["_measurement"] == "telemetry")
  |> filter(fn: (r) => r["_field"] == "floatValue")
  |> filter(fn: (r) => r["device"] == "v1-main-bmv")
  |> filter(fn: (r) => r["field"] == "Power")`

func main() {
	ic := influxClient()
	ia := ic.QueryAPI(influxOrg())

	ctx := context.Background()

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
		stats.Add(1)
	}
	if result.Err() != nil {
		fmt.Printf("Query error: %s\n", result.Err().Error())
	}
}
