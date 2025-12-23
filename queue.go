package main

import (
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"
)

type Message struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

type Queue struct {
	capacity uint64
	mask     uint64
	head     uint64
	tail     uint64
	buffer   []cell
}

type cell struct {
	sequence uint64
	value    Message
	_        [7]uint64 // cache lune padding (64 bytes total)
}

func NewQueue(capacity int) *Queue {
	if capacity <= 0 || (capacity&(capacity-1)) != 0 {
		panic("capacity must be positive power of 2")
	}
	q := &Queue{
		capacity: uint64(capacity),
		mask:     uint64(capacity - 1),
		buffer:   make([]cell, capacity),
	}
	for i := range q.buffer {
		q.buffer[i].sequence = uint64(i)
	}
	return q
}

func (q *Queue) Enqueue(value Message) bool {
	for {
		tail := atomic.LoadUint64(&q.tail)
		idx := tail & q.mask
		seq := atomic.LoadUint64(&q.buffer[idx].sequence)
		diff := int64(seq) - int64(tail)
		if diff == 0 {
			// slot is free
			if atomic.CompareAndSwapUint64(&q.tail, tail, tail+1) {
				*(*Message)(unsafe.Pointer(&q.buffer[idx].value)) = value
				atomic.StoreUint64(&q.buffer[idx].sequence, tail+1)
				return true
			}
		} else if diff < 0 {
			// queue is full
			return false
		} else {
			// another producer is working, spin
			runtime.Gosched()
		}
	}
}

func (q *Queue) Dequeue() (Message, bool) {
	var zero Message
	for {
		head := atomic.LoadUint64(&q.head)
		idx := head & q.mask
		seq := atomic.LoadUint64(&q.buffer[idx].sequence)
		diff := int64(seq) - int64(head+1)

		if diff == 0 {
			// slot has data
			if atomic.CompareAndSwapUint64(&q.head, head, head+1) {
				value := *(*Message)(unsafe.Pointer(&q.buffer[idx].value))
				atomic.StoreUint64(&q.buffer[idx].sequence, head+q.capacity+1)
				return value, true
			}
		} else if diff < 0 {
			// queue is empty
			return zero, false
		} else {
			runtime.Gosched()
		}
	}
}

type Storage struct {
	mu    sync.RWMutex
	keys  map[string]struct{}
	queue *Queue
}

func NewStorage() *Storage {
	return &Storage{
		mu:    sync.RWMutex{},
		keys:  make(map[string]struct{}),
		queue: NewQueue(1 << 16),
	}
}

func (s *Storage) Enqueue(msg Message) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.keys[msg.ID]; ok {
		return false
	}
	s.keys[msg.ID] = struct{}{}
	return s.queue.Enqueue(msg)
}

func (s *Storage) Dequeue() (Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.queue.Dequeue()
	if !ok {
		return Message{}, false
	}
	delete(s.keys, item.ID)
	return item, true
}
