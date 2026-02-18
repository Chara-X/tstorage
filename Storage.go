package tstorage

import (
	"container/list"
	"context"
	"encoding/json"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/nakabonne/tstorage"
)

var _ tstorage.Storage

// [tstorage.Storage]
type Storage struct {
	dataPath   string
	metrics    map[string][]*DataPoint
	timestamps *list.List
	mu         sync.RWMutex
	wg         sync.WaitGroup
	cancel     context.CancelFunc
}

// [tstorage.NewStorage]
func NewStorage(dataPath string, partitionDuration, retentionDuration time.Duration) (*Storage, error) {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Storage{dataPath, make(map[string][]*DataPoint), list.New(), sync.RWMutex{}, sync.WaitGroup{}, cancel}
	if err := os.MkdirAll(s.dataPath, fs.ModePerm); err != nil {
		panic(err)
	}
	partitions, err := os.ReadDir(s.dataPath)
	if err != nil {
		panic(err)
	}
	s.timestamps = list.New()
	for _, partition := range partitions {
		timestamp, err := strconv.ParseInt(partition.Name()[2:], 10, 64)
		if err != nil {
			panic(err)
		}
		s.timestamps.PushBack(timestamp)
	}
	s.wg.Go(func() {
		ticker := time.NewTicker(partitionDuration)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
			case <-ctx.Done():
			}
			func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				timestamp := int64(math.MaxInt64)
				for _, points := range s.metrics {
					if point := points[0]; timestamp > point.Timestamp {
						timestamp = point.Timestamp
					}
				}
				if timestamp < math.MaxInt64 {
					path := filepath.Join(s.dataPath, "p-"+strconv.FormatInt(timestamp, 10))
					if err := os.MkdirAll(path, fs.ModePerm); err != nil {
						panic(err)
					}
					for metric, points := range s.metrics {
						f, err := os.Create(filepath.Join(path, metric+".json"))
						if err != nil {
							panic(err)
						}
						defer f.Close()
						if err := json.NewEncoder(f).Encode(points); err != nil {
							panic(err)
						}
					}
					s.metrics = make(map[string][]*DataPoint)
					s.timestamps.PushBack(timestamp)
				}
			}()
			if ctx.Err() != nil {
				return
			}
		}
	})
	s.wg.Go(func() {
		ticker := time.NewTicker(retentionDuration)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				func() {
					s.mu.Lock()
					defer s.mu.Unlock()
					for e := s.timestamps.Front(); e != nil; {
						timestamp := e.Value.(int64)
						if time.Since(time.Unix(0, timestamp)) > retentionDuration {
							if err := os.RemoveAll(filepath.Join(s.dataPath, "p-"+strconv.FormatInt(timestamp, 10))); err != nil {
								panic(err)
							}
							next := e.Next()
							s.timestamps.Remove(e)
							e = next
						} else {
							break
						}
					}
				}()
			case <-ctx.Done():
				return
			}
		}
	})
	return s, nil
}

// [tstorage.Storage.InsertRows]
func (s *Storage) InsertRows(rows []Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range rows {
		s.metrics[row.Metric] = append(s.metrics[row.Metric], &row.DataPoint)
	}
	return nil
}

// [tstorage.Storage.Select]
func (s *Storage) Select(metric string, labels []Label, start, end int64) ([]*DataPoint, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var points []*DataPoint
	for e := s.timestamps.Front(); e != nil; e = e.Next() {
		timestamp := e.Value.(int64)
		if e.Next() != nil && e.Next().Value.(int64) < start {
			continue
		}
		if timestamp > end {
			break
		}
		f, err := os.Open(filepath.Join(s.dataPath, "p-"+strconv.FormatInt(timestamp, 10), metric+".json"))
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			panic(err)
		}
		defer f.Close()
		var metric []*DataPoint
		if err := json.NewDecoder(f).Decode(&metric); err != nil {
			panic(err)
		}
		for _, point := range metric {
			if point.Timestamp < start {
				continue
			}
			if point.Timestamp > end {
				break
			}
			points = append(points, point)
		}
	}
	for _, point := range s.metrics[metric] {
		if point.Timestamp < start {
			continue
		}
		if point.Timestamp > end {
			break
		}
		points = append(points, point)
	}
	return points, nil
}

// [tstorage.Storage.Close]
func (s *Storage) Close() error {
	s.cancel()
	s.wg.Wait()
	return nil
}
