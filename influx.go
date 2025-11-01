package main

import (
	"os"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
)

func influxClient() influxdb2.Client {
	influxURL := os.Getenv("INFLUX_URL")
	if influxURL == "" {
		panic("INFLUX_URL environment variable not set")
	}

	influxToken := os.Getenv("INFLUX_TOKEN")
	if influxToken == "" {
		panic("INFLUX_TOKEN environment variable not set")
	}

	client := influxdb2.NewClientWithOptions(
		influxURL, influxToken,
		influxdb2.DefaultOptions().
			SetHTTPRequestTimeout(3600*24), // set request timeout to 24 hours
	)
	return client
}

func influxOrg() string {
	influxOrg := os.Getenv("INFLUX_ORG")
	if influxOrg == "" {
		panic("INFLUX_ORG environment variable not set")
	}
	return influxOrg
}
