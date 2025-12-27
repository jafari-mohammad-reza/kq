package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
)

type Command struct {
	Action  string `json:"action"`
	Message []byte `json:"message"`
}

func main() {
	conf, err := LoadConfig()
	if err != nil {
		log.Fatalf("failed to load configs: %s", err.Error())
		return
	}
	server, err := InitListener(conf.Port)
	if err != nil {
		log.Fatalf("failed to init server: %s", err.Error())
		return
	}
	log.Printf("running server on %d", conf.Port)
	defer server.Close()
	storage, err := NewStorage()
	if err != nil {
		log.Fatalf("failed to create new storage: %s", err.Error())
		return
	}
	for {
		conn, err := server.Accept()
		if err != nil {
			log.Printf("failed to accept connection: %s", err.Error())
		}
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		content := buf[:n]
		var cmd Command
		if err := json.Unmarshal(content, &cmd); err != nil {
			conn.Write([]byte("failed to unmarshal message\n"))
			conn.Close()
			continue
		}
		switch cmd.Action {
		case "enqueue":
			var msg Message
			if err := json.Unmarshal(cmd.Message, &msg); err != nil {
				conn.Write([]byte("failed to unmarshal message\n"))
				conn.Close()
				continue
			}
			if ok := storage.Enqueue(msg); !ok {
				conn.Write([]byte("failed to enqueue message\n"))
				conn.Close()
				continue
			}
		case "dequeue":
			msg, ok := storage.Dequeue()
			if !ok {
				conn.Write([]byte("failed to dequeue message\n"))
				conn.Close()
				continue
			}
			buf, err := json.Marshal(msg)
			if err != nil {
				conn.Write([]byte("failed to marshal message\n"))
				conn.Close()
				continue
			}
			conn.Write(buf)
		default:
			conn.Write([]byte("invalid action\n"))
			conn.Close()
			continue
		}

		conn.Close()
	}
}

type Config struct {
	Port int `yaml:"port"`
}

func LoadConfig() (*Config, error) {
	file, err := os.OpenFile("config.yaml", os.O_RDONLY, 0755)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	buf := make([]byte, 1024)
	n, err := file.Read(buf)
	if err != nil {
		return nil, err
	}
	content := string(buf[:n])
	lines := strings.Split(content, "\n")
	config := Config{}
	for _, line := range lines {
		if line == "" {
			continue
		}
		s := strings.Split(line, ":")
		if len(s) < 2 {
			continue
		}
		key, val := strings.TrimSpace(s[0]), strings.TrimSpace(s[1])

		switch key {
		case "port":
			port, err := strconv.Atoi(val)
			if err != nil {
				continue
			}
			config.Port = port
		}
	}
	return &config, nil
}

func InitListener(port int) (net.Listener, error) {
	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		return nil, err
	}
	return ln, nil
}
