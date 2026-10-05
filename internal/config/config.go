// Package config loads configuration from environment variables (12-factor).
// A local .env file is loaded first when present (never in production images).
package config

import (
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	App    App
	HTTP   HTTP
	Log    Log
	DB     DB
	Redis  Redis
	Kafka  Kafka
	Outbox Relay `envPrefix:"OUTBOX_"`
	Inbox  Relay `envPrefix:"INBOX_"`
	Worker Worker
	Client Client
}

type App struct {
	Name        string `env:"APP_NAME"         envDefault:"template"`
	Env         string `env:"APP_ENV"          envDefault:"dev"` // dev | prod
	ServiceCode string `env:"APP_SERVICE_CODE" envDefault:"template"`
	TimeZone    string `env:"APP_TIME_ZONE"    envDefault:"Asia/Ho_Chi_Minh"`
}

type HTTP struct {
	Port              int           `env:"HTTP_PORT"                envDefault:"8080"`
	ReadHeaderTimeout time.Duration `env:"HTTP_READ_HEADER_TIMEOUT" envDefault:"5s"`
	ReadTimeout       time.Duration `env:"HTTP_READ_TIMEOUT"        envDefault:"30s"`
	WriteTimeout      time.Duration `env:"HTTP_WRITE_TIMEOUT"       envDefault:"90s"`
	IdleTimeout       time.Duration `env:"HTTP_IDLE_TIMEOUT"        envDefault:"120s"`
	RequestTimeout    time.Duration `env:"HTTP_REQUEST_TIMEOUT"     envDefault:"60s"`
	MaxBodyBytes      int64         `env:"HTTP_MAX_BODY_BYTES"      envDefault:"1048576"`
	// ShutdownDelay keeps serving after readiness turns DOWN so load balancers can drain (k8s).
	ShutdownDelay   time.Duration `env:"HTTP_SHUTDOWN_DELAY"   envDefault:"0s"`
	ShutdownTimeout time.Duration `env:"HTTP_SHUTDOWN_TIMEOUT" envDefault:"30s"`
}

type Log struct {
	Level  string `env:"LOG_LEVEL"  envDefault:"info"` // debug | info | warn | error
	Format string `env:"LOG_FORMAT" envDefault:"json"` // json | text
}

type DB struct {
	Host            string        `env:"DB_HOST"     envDefault:"localhost"`
	Port            int           `env:"DB_PORT"     envDefault:"5432"`
	Name            string        `env:"DB_NAME"     envDefault:"template"`
	User            string        `env:"DB_USER"     envDefault:"admin"`
	Password        string        `env:"DB_PASSWORD" envDefault:"admin"`
	SSLMode         string        `env:"DB_SSLMODE"  envDefault:"disable"`
	MaxConns        int32         `env:"DB_MAX_CONNS"         envDefault:"20"`
	MinConns        int32         `env:"DB_MIN_CONNS"         envDefault:"2"`
	MaxConnLifetime time.Duration `env:"DB_MAX_CONN_LIFETIME" envDefault:"1h"`
	MaxConnIdleTime time.Duration `env:"DB_MAX_CONN_IDLE_TIME" envDefault:"30m"`
	MigrateOnStart  bool          `env:"DB_MIGRATE_ON_START"  envDefault:"true"`
}

func (d DB) DSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s", d.User, d.Password, d.Host, d.Port, d.Name, d.SSLMode)
}

type Redis struct {
	Host         string        `env:"REDIS_HOST"          envDefault:"localhost"`
	Port         int           `env:"REDIS_PORT"          envDefault:"6379"`
	Password     string        `env:"REDIS_PASSWORD"`
	DB           int           `env:"REDIS_DB"            envDefault:"0"`
	DialTimeout  time.Duration `env:"REDIS_DIAL_TIMEOUT"  envDefault:"2s"`
	ReadTimeout  time.Duration `env:"REDIS_READ_TIMEOUT"  envDefault:"2s"`
	WriteTimeout time.Duration `env:"REDIS_WRITE_TIMEOUT" envDefault:"2s"`
	PoolSize     int           `env:"REDIS_POOL_SIZE"     envDefault:"0"` // 0 = 10 * GOMAXPROCS
	CacheTTL     time.Duration `env:"REDIS_CACHE_TTL"     envDefault:"10m"`
}

func (r Redis) Addr() string { return fmt.Sprintf("%s:%d", r.Host, r.Port) }

type Kafka struct {
	Brokers           []string      `env:"KAFKA_BROKERS"            envDefault:"localhost:9092" envSeparator:","`
	ConsumerGroup     string        `env:"KAFKA_CONSUMER_GROUP"     envDefault:"template"`
	TopicPartitions   int32         `env:"KAFKA_TOPIC_PARTITIONS"   envDefault:"3"`
	TopicReplicas     int16         `env:"KAFKA_TOPIC_REPLICAS"     envDefault:"1"`
	MaxPollRecords    int           `env:"KAFKA_MAX_POLL_RECORDS"   envDefault:"200"`
	ProduceTimeout    time.Duration `env:"KAFKA_PRODUCE_TIMEOUT"    envDefault:"3s"`
	RetryInitial      time.Duration `env:"KAFKA_RETRY_INITIAL"      envDefault:"500ms"`
	RetryMax          time.Duration `env:"KAFKA_RETRY_MAX"          envDefault:"10s"`
	RetryMaxElapsed   time.Duration `env:"KAFKA_RETRY_MAX_ELAPSED"  envDefault:"60s"`
	ConsumerEnabled   bool          `env:"KAFKA_CONSUMER_ENABLED"   envDefault:"true"`
	DeadLetterEnabled bool          `env:"KAFKA_DLT_ENABLED"        envDefault:"true"`
}

// Relay configures the outbox relay / inbox sweeper.
type Relay struct {
	Interval    time.Duration `env:"RELAY_INTERVAL"     envDefault:"5s"`
	StaleAfter  time.Duration `env:"RELAY_STALE_AFTER"  envDefault:"30s"`
	BatchSize   int32         `env:"RELAY_BATCH_SIZE"   envDefault:"100"`
	MaxAttempts int32         `env:"RELAY_MAX_ATTEMPTS" envDefault:"10"`
}

// Worker configures the bounded pool used for CPU-bound background work.
type Worker struct {
	PoolSize  int `env:"WORKER_POOL_SIZE"  envDefault:"0"` // 0 = GOMAXPROCS
	QueueSize int `env:"WORKER_QUEUE_SIZE" envDefault:"10000"`
}

type Client struct {
	Timeout        time.Duration `env:"HTTP_CLIENT_TIMEOUT"         envDefault:"5s"`
	ConnectTimeout time.Duration `env:"HTTP_CLIENT_CONNECT_TIMEOUT" envDefault:"5s"`
	RandomUserURL  string        `env:"RANDOMUSER_SERVICE_URL"      envDefault:"https://randomuser.me"`
}

// Load reads .env (if any) then the environment. Real env vars win over .env.
func Load(dotenvFiles ...string) (*Config, error) {
	if len(dotenvFiles) == 0 {
		dotenvFiles = []string{".env"}
	}
	for _, f := range dotenvFiles {
		_ = godotenv.Load(f) // missing file is fine
	}
	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return &cfg, nil
}

func (c *Config) IsProd() bool { return c.App.Env == "prod" }
