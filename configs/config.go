package configs

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	ServerAddr   string
	RabbitMQURL  string
	WorkerCount  int
	ExecTimeout  time.Duration
	MemoryLimit  int64 // bytes
	CPUQuota     int64
	DockerImage  string
}

func Load() Config {
	return Config{
		ServerAddr:  envOrDefault("SERVER_ADDR", ":8080"),
		RabbitMQURL: envOrDefault("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/"),
		WorkerCount: envIntOrDefault("WORKER_COUNT", 3),
		ExecTimeout: time.Duration(envIntOrDefault("EXEC_TIMEOUT_SECONDS", 10)) * time.Second,
		MemoryLimit: int64(envIntOrDefault("MEMORY_LIMIT_MB", 128)) * 1024 * 1024,
		CPUQuota:    int64(envIntOrDefault("CPU_QUOTA", 100000)),
		DockerImage: envOrDefault("DOCKER_IMAGE", "golang:alpine"),
	}
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
