package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

type Message struct {
	ID   string `json:"id"`
	Text string `json:"text"`
}

type Queue struct {
	capacity uint64
	mask     uint64
	head     atomic.Uint64
	tail     atomic.Uint64
	buffer   []cell
}

type cell struct {
	sequence atomic.Uint64
	value    Message
	_        [56]byte // pad to 64 bytes (8 + 24 + 32 = 64 on 64-bit)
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
		q.buffer[i].sequence.Store(uint64(i))
	}
	return q
}

func (q *Queue) Enqueue(value Message) bool {
	for {
		tail := q.tail.Load()
		idx := tail & q.mask
		seq := q.buffer[idx].sequence.Load()

		if seq == tail {
			if q.tail.CompareAndSwap(tail, tail+1) {
				q.buffer[idx].value = value
				q.buffer[idx].sequence.Store(tail + 1)
				return true
			}
		} else if int64(seq)-int64(tail) < 0 {
			return false
		} else {
			runtime.Gosched()
		}
	}
}

func (q *Queue) Dequeue() (Message, bool) {
	var zero Message
	for {
		head := q.head.Load()
		idx := head & q.mask
		seq := q.buffer[idx].sequence.Load()

		if seq == head+1 {
			if q.head.CompareAndSwap(head, head+1) {
				value := q.buffer[idx].value
				q.buffer[idx].sequence.Store(head + q.capacity)
				return value, true
			}
		} else if seq <= head {
			return zero, false
		} else {
			runtime.Gosched()
		}
	}
}

type Storage struct {
	mu     sync.Mutex
	keys   map[string]struct{}
	queue  *Queue
	aof    *os.File
	writer *bufio.Writer
}

func NewStorage() (*Storage, error) {
	aof, err := os.OpenFile("aof", os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	s := &Storage{
		keys:   make(map[string]struct{}),
		queue:  NewQueue(1 << 16),
		aof:    aof,
		writer: bufio.NewWriter(aof),
	}

	if err := s.replayAOF(); err != nil {
		aof.Close()
		return nil, err
	}

	return s, nil
}

func (s *Storage) replayAOF() error {
	if _, err := s.aof.Seek(0, 0); err != nil {
		return err
	}

	scanner := bufio.NewScanner(s.aof)
	temp := make(map[string]Message)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, "-", 2)
		if len(parts) != 2 {
			continue
		}
		action, rest := parts[0], parts[1]

		switch action {
		case "append":
			subParts := strings.SplitN(rest, "_", 2)
			if len(subParts) != 2 {
				continue
			}
			id := subParts[0]
			var msg Message
			if err := json.Unmarshal([]byte(subParts[1]), &msg); err != nil {
				continue
			}
			if msg.ID != id {
				continue
			}
			temp[id] = msg

		case "remove":
			delete(temp, rest)
		}
	}

	if err := scanner.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for id, msg := range temp {
		if _, exists := s.keys[id]; !exists {
			s.keys[id] = struct{}{}
			s.queue.Enqueue(msg)
		}
	}

	return nil
}

func (s *Storage) Enqueue(msg Message) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.keys[msg.ID]; ok {
		return false
	}

	msgJson, err := json.Marshal(msg)
	if err != nil {
		log.Printf("marshal failed for %s: %v", msg.ID, err)
		return false
	}

	if err := s.logAOF("append", msg.ID, msgJson); err != nil {
		log.Printf("AOF append failed for %s: %v", msg.ID, err)
		return false
	}

	s.keys[msg.ID] = struct{}{}
	return s.queue.Enqueue(msg)
}

func (s *Storage) Dequeue() (Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	msg, ok := s.queue.Dequeue()
	if !ok {
		return Message{}, false
	}

	if err := s.logAOF("remove", msg.ID, nil); err != nil {
		log.Printf("AOF remove failed for %s: %v", msg.ID, err)
	}

	delete(s.keys, msg.ID)
	return msg, true
}

func (s *Storage) logAOF(action, id string, payload []byte) error {
	var line string
	if action == "append" {
		line = fmt.Sprintf("append-%s_%s\n", id, payload)
	} else {
		line = fmt.Sprintf("remove-%s\n", id)
	}

	_, err := s.writer.WriteString(line)
	if err != nil {
		return err
	}
	return s.writer.Flush()
}

func (s *Storage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.writer.Flush(); err != nil {
		return err
	}
	return s.aof.Close()
}
