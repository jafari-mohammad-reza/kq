package main

import (
	"fmt"
	"os"
	"testing"
)

func TestStorage_BasicOperations(t *testing.T) {
	os.Remove("aof")

	s, err := NewStorage()
	if err != nil {
		t.Fatalf("NewStorage failed: %v", err)
	}
	defer s.Close()

	msg1 := Message{ID: "1", Text: "hello"}
	msg2 := Message{ID: "2", Text: "world"}

	if !s.Enqueue(msg1) {
		t.Fatal("Enqueue msg1 failed")
	}
	if !s.Enqueue(msg2) {
		t.Fatal("Enqueue msg2 failed")
	}

	if s.Enqueue(msg1) {
		t.Fatal("Duplicate enqueue should return false")
	}

	m, ok := s.Dequeue()
	if !ok || m.ID != "1" || m.Text != "hello" {
		t.Fatalf("Dequeue got %+v, want msg1", m)
	}

	m, ok = s.Dequeue()
	if !ok || m.ID != "2" || m.Text != "world" {
		t.Fatalf("Dequeue got %+v, want msg2", m)
	}

	_, ok = s.Dequeue()
	if ok {
		t.Fatal("Dequeue on empty should return false")
	}
}

func TestStorage_PersistenceAcrossRestart(t *testing.T) {
	os.Remove("aof")

	{
		s, err := NewStorage()
		if err != nil {
			t.Fatalf("NewStorage failed: %v", err)
		}

		s.Enqueue(Message{ID: "a", Text: "alpha"})
		s.Enqueue(Message{ID: "b", Text: "beta"})
		s.Dequeue()

		if err := s.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	}

	s2, err := NewStorage()
	if err != nil {
		t.Fatalf("Second NewStorage failed: %v", err)
	}
	defer s2.Close()

	m, ok := s2.Dequeue()
	if !ok || m.ID != "b" || m.Text != "beta" {
		t.Fatalf("After restart, expected msg b, got %+v", m)
	}

	_, ok = s2.Dequeue()
	if ok {
		t.Fatal("After restart, queue should be empty after one dequeue")
	}
}

func TestStorage_FullQueue(t *testing.T) {
	os.Remove("aof")

	s, err := NewStorage()
	if err != nil {
		t.Fatalf("NewStorage failed: %v", err)
	}
	defer s.Close()

	capacity := 1 << 16
	for i := 0; i < capacity; i++ {
		id := fmt.Sprintf("msg-%d", i)
		if !s.Enqueue(Message{ID: id, Text: "msg"}) {
			t.Fatalf("Failed to enqueue at %d", i)
		}
	}

	if s.Enqueue(Message{ID: "extra", Text: "should fail"}) {
		t.Fatal("Enqueue on full queue should return false")
	}
}

func TestStorage_CorruptedAOFRecovery(t *testing.T) {
	os.Remove("aof")

	f, _ := os.Create("aof")
	f.WriteString("append-id1_{\"id\":\"id1\",\"text\":\"bad\"}\n")
	f.WriteString("invalid line\n")
	f.WriteString("append-id2_{\"id\":\"id2\",\"text\":\"ok\"}\n")
	f.WriteString("remove-id1\n")
	f.Close()

	s, err := NewStorage()
	if err != nil {
		t.Fatalf("NewStorage with corrupted AOF failed: %v", err)
	}
	defer s.Close()

	m, ok := s.Dequeue()
	if !ok || m.ID != "id2" {
		t.Fatalf("Expected only id2 after recovery, got %+v", m)
	}

	_, ok = s.Dequeue()
	if ok {
		t.Fatal("Queue should have only one valid message")
	}
}
