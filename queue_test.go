package main

import (
	"sync"
	"testing"
)

func TestStorage_BasicEnqueueDequeue(t *testing.T) {
	s := NewStorage()

	msg1 := Message{ID: "1", Text: "hello"}
	msg2 := Message{ID: "2", Text: "world"}

	if !s.Enqueue(msg1) {
		t.Fatal("enqueue failed")
	}
	if !s.Enqueue(msg2) {
		t.Fatal("enqueue failed")
	}

	if s.Enqueue(msg1) {
		t.Fatal("duplicate enqueue should fail")
	}

	m, ok := s.Dequeue()
	if !ok || m.ID != "1" || m.Text != "hello" {
		t.Fatal("dequeue wrong")
	}

	m, ok = s.Dequeue()
	if !ok || m.ID != "2" || m.Text != "world" {
		t.Fatal("dequeue wrong")
	}

	_, ok = s.Dequeue()
	if ok {
		t.Fatal("dequeue on empty should fail")
	}
}

func benchmarkStorage(b *testing.B, producers, consumers int) {
	s := NewStorage()
	n := b.N

	var wg sync.WaitGroup
	wg.Add(producers + consumers)

	b.ResetTimer()

	for p := 0; p < producers; p++ {
		go func() {
			defer wg.Done()
			for i := 0; i < n/producers; i++ {
				msg := Message{ID: string(rune(i)), Text: "msg"}
				for !s.Enqueue(msg) {
				}
			}
		}()
	}

	for c := 0; c < consumers; c++ {
		go func() {
			defer wg.Done()
			received := 0
			target := n / consumers
			for received < target {
				if _, ok := s.Dequeue(); ok {
					received++
				}
			}
		}()
	}

	wg.Wait()
}

func BenchmarkStorage_1P1C(b *testing.B) {
	benchmarkStorage(b, 1, 1)
}

func BenchmarkStorage_2P2C(b *testing.B) {
	benchmarkStorage(b, 2, 2)
}

func BenchmarkStorage_4P4C(b *testing.B) {
	benchmarkStorage(b, 4, 4)
}

func BenchmarkStorage_8P8C(b *testing.B) {
	benchmarkStorage(b, 8, 8)
}

func BenchmarkStorage_16P16C(b *testing.B) {
	benchmarkStorage(b, 16, 16)
}
