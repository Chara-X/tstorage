package tstorage_test

import (
	"fmt"
	"time"

	"github.com/Chara-X/tstorage"
)

func ExampleStorage_partitionDuration() {
	s, _ := tstorage.NewStorage("./data-partitionDuration", 100*time.Millisecond, time.Hour)
	defer s.Close()
	if err := s.InsertRows([]tstorage.Row{{
		Metric:    "cpu_usage",
		DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000000, Value: 0.1},
	}, {
		Metric:    "cpu_usage",
		DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000001, Value: 0.2},
	}, {
		Metric:    "cpu_usage",
		DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000002, Value: 0.3},
	}}); err != nil {
		panic(err)
	}
	time.Sleep(200 * time.Millisecond)
	if err := s.InsertRows([]tstorage.Row{{
		Metric:    "cpu_usage",
		DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000004, Value: 0.4},
	}, {
		Metric:    "cpu_usage",
		DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000005, Value: 0.5},
	}}); err != nil {
		panic(err)
	}
	points, _ := s.Select("cpu_usage", nil, 1600000000000000000, 1600000000000000001)
	for _, p := range points {
		fmt.Printf("timestamp: %v, value: %v\n", p.Timestamp, p.Value)
	}
	// Output:
	// timestamp: 1600000000000000000, value: 0.1
	// timestamp: 1600000000000000001, value: 0.2
}
func ExampleStorage_retentionDuration() {
	s, _ := tstorage.NewStorage("./data-retentionDuration", 100*time.Millisecond, 200*time.Millisecond)
	defer s.Close()
	_ = s.InsertRows([]tstorage.Row{
		{
			Metric:    "cpu_usage",
			DataPoint: tstorage.DataPoint{Timestamp: 1600000000000000000, Value: 0.1},
		},
	})
	time.Sleep(300 * time.Millisecond)
	points, _ := s.Select("cpu_usage", nil, 1600000000000000000, 1600000000000000001)
	fmt.Printf("points found: %d\n", len(points))
	// Output:
	// points found: 0
}
