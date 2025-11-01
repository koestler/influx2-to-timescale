package main

import (
	"fmt"
	"time"
)

const statsTickInterval = time.Second

type Stats struct {
	start     time.Time
	tickTime  time.Time
	tickCount int

	close  chan struct{}
	closed chan struct{}
	add    chan int
	count  int
}

func NewStats() *Stats {
	now := time.Now()
	s := &Stats{
		start:    now,
		tickTime: now,
		close:    make(chan struct{}),
		closed:   make(chan struct{}),
		add:      make(chan int),
	}
	go s.run()
	return s
}

func (s *Stats) Close() {
	close(s.close)
	<-s.closed
}

func (s *Stats) run() {
	t := time.NewTicker(statsTickInterval)
	defer t.Stop()

	for {
		select {
		case <-s.close:
			fmt.Printf("total points: %s\n", hInt(s.count))
			close(s.closed)
			return
		case <-t.C:
			now := time.Now()
			elapsed := now.Sub(s.tickTime).Seconds()
			count := s.count - s.tickCount
			rate := float64(count) / elapsed
			fmt.Printf("Rate: %s points/sec\n", hFloat(rate))
			s.tickTime = now
			s.tickCount = s.count
		case n := <-s.add:
			s.count += n
		}
	}
}

func (s *Stats) Add(n int) {
	s.add <- n
}

// hInt formats integer n into human-readable format with k and M suffixes
func hInt(n int) string {
	switch {
	case n >= 1_000_000:
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	case n >= 1_000:
		return fmt.Sprintf("%.1fk", float64(n)/1_000)
	default:
		return fmt.Sprintf("%d", n)
	}
}

func hFloat(f float64) string {
	return hInt(int(f))
}
