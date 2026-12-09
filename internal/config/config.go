package config

import (
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"github.com/pkg/errors"
	"github.com/spf13/viper"
)

type Config struct {
	App    App
	HTTP   HTTP
	Log    Log
	DB     DB
	Redis  Redis
	Kafka  Kafka
	Outbox Relay
	Inbox  Relay
	Worker Worker
	Client Client
	JWT    JWT
}

type App struct {
	Name        string
	Env         string
	ServiceCode string
	TimeZone    string
}

type HTTP struct {
	Port              int
	ReadHeaderTimeout time.Duration
	ReadTimeout       time.Duration
	WriteTimeout      time.Duration
	IdleTimeout       time.Duration
	RequestTimeout    time.Duration
	MaxBodyBytes      int64

	ShutdownDelay   time.Duration
	ShutdownTimeout time.Duration
}

type Log struct {
	Level  string
	Format string
}

type DB struct {
	Host            string
	Port            int
	Name            string
	User            string
	Password        string
	SSLMode         string
	MaxConns        int
	MinConns        int
	MaxConnLifetime time.Duration
	MaxConnIdleTime time.Duration
	MigrateOnStart  bool
}

func (d DB) DSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s", d.User, d.Password, d.Host, d.Port, d.Name, d.SSLMode)
}

type Redis struct {
	Host         string
	Port         int
	Password     string
	DB           int
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	PoolSize     int
}

func (r Redis) Addr() string { return fmt.Sprintf("%s:%d", r.Host, r.Port) }

type Kafka struct {
	Brokers           []string
	Version           string
	ConsumerGroup     string
	TopicPartitions   int32
	TopicReplicas     int16
	ProduceTimeout    time.Duration
	RetryInitial      time.Duration
	RetryMax          time.Duration
	RetryMaxElapsed   time.Duration
	ConsumerEnabled   bool
	DeadLetterEnabled bool
}

type Relay struct {
	Interval    time.Duration
	StaleAfter  time.Duration
	BatchSize   int32
	MaxAttempts int32
}

type Worker struct {
	PoolSize  int
	QueueSize int
}

type Client struct {
	Timeout        time.Duration
	ConnectTimeout time.Duration
	RandomUserURL  string
}

type JWT struct {
	Secret            string
	Issuer            string
	TTL               time.Duration
	DemoIssuerEnabled bool
}

var defaults = map[string]any{
	"APP_NAME":         "template",
	"APP_ENV":          "dev",
	"APP_SERVICE_CODE": "template",
	"APP_TIME_ZONE":    "Asia/Ho_Chi_Minh",

	"HTTP_PORT":                "8080",
	"HTTP_READ_HEADER_TIMEOUT": "5s",
	"HTTP_READ_TIMEOUT":        "30s",
	"HTTP_WRITE_TIMEOUT":       "90s",
	"HTTP_IDLE_TIMEOUT":        "120s",
	"HTTP_REQUEST_TIMEOUT":     "60s",
	"HTTP_MAX_BODY_BYTES":      "1048576",
	"HTTP_SHUTDOWN_DELAY":      "0s",
	"HTTP_SHUTDOWN_TIMEOUT":    "30s",

	"LOG_LEVEL":  "info",
	"LOG_FORMAT": "json",

	"DB_HOST":               "localhost",
	"DB_PORT":               "5432",
	"DB_NAME":               "template",
	"DB_USER":               "admin",
	"DB_PASSWORD":           "admin",
	"DB_SSLMODE":            "disable",
	"DB_MAX_CONNS":          "20",
	"DB_MIN_CONNS":          "2",
	"DB_MAX_CONN_LIFETIME":  "1h",
	"DB_MAX_CONN_IDLE_TIME": "30m",
	"DB_MIGRATE_ON_START":   "true",

	"REDIS_HOST":          "localhost",
	"REDIS_PORT":          "6379",
	"REDIS_PASSWORD":      "",
	"REDIS_DB":            "0",
	"REDIS_DIAL_TIMEOUT":  "2s",
	"REDIS_READ_TIMEOUT":  "2s",
	"REDIS_WRITE_TIMEOUT": "2s",
	"REDIS_POOL_SIZE":     "0",

	"KAFKA_BROKERS":           "localhost:9092",
	"KAFKA_VERSION":           "3.3.1",
	"KAFKA_CONSUMER_GROUP":    "template",
	"KAFKA_TOPIC_PARTITIONS":  "3",
	"KAFKA_TOPIC_REPLICAS":    "1",
	"KAFKA_PRODUCE_TIMEOUT":   "3s",
	"KAFKA_RETRY_INITIAL":     "500ms",
	"KAFKA_RETRY_MAX":         "10s",
	"KAFKA_RETRY_MAX_ELAPSED": "60s",
	"KAFKA_CONSUMER_ENABLED":  "true",
	"KAFKA_DLT_ENABLED":       "true",

	"OUTBOX_RELAY_INTERVAL":     "5s",
	"OUTBOX_RELAY_STALE_AFTER":  "30s",
	"OUTBOX_RELAY_BATCH_SIZE":   "100",
	"OUTBOX_RELAY_MAX_ATTEMPTS": "10",
	"INBOX_RELAY_INTERVAL":      "5s",
	"INBOX_RELAY_STALE_AFTER":   "30s",
	"INBOX_RELAY_BATCH_SIZE":    "100",
	"INBOX_RELAY_MAX_ATTEMPTS":  "10",

	"WORKER_POOL_SIZE":  "0",
	"WORKER_QUEUE_SIZE": "10000",

	"HTTP_CLIENT_TIMEOUT":         "5s",
	"HTTP_CLIENT_CONNECT_TIMEOUT": "5s",
	"RANDOMUSER_SERVICE_URL":      "https://randomuser.me",

	"JWT_SECRET":              "",
	"JWT_ISSUER":              "template",
	"JWT_TTL":                 "1h",
	"JWT_DEMO_ISSUER_ENABLED": "false",
}

func Load(dotenvFiles ...string) (*Config, error) {
	if len(dotenvFiles) == 0 {
		dotenvFiles = []string{".env"}
	}
	v := viper.New()
	for k, val := range defaults {
		v.SetDefault(k, val)
	}
	v.AutomaticEnv()
	for _, f := range dotenvFiles {
		v.SetConfigFile(f)
		v.SetConfigType("env")
		if err := v.MergeInConfig(); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, errors.Wrapf(err, "config: read %s", f)
		}
	}
	r := reader{v: v}
	cfg := &Config{
		App: App{
			Name:        r.str("APP_NAME"),
			Env:         r.str("APP_ENV"),
			ServiceCode: r.str("APP_SERVICE_CODE"),
			TimeZone:    r.str("APP_TIME_ZONE"),
		},
		HTTP: HTTP{
			Port:              r.int("HTTP_PORT"),
			ReadHeaderTimeout: r.duration("HTTP_READ_HEADER_TIMEOUT"),
			ReadTimeout:       r.duration("HTTP_READ_TIMEOUT"),
			WriteTimeout:      r.duration("HTTP_WRITE_TIMEOUT"),
			IdleTimeout:       r.duration("HTTP_IDLE_TIMEOUT"),
			RequestTimeout:    r.duration("HTTP_REQUEST_TIMEOUT"),
			MaxBodyBytes:      r.int64("HTTP_MAX_BODY_BYTES"),
			ShutdownDelay:     r.duration("HTTP_SHUTDOWN_DELAY"),
			ShutdownTimeout:   r.duration("HTTP_SHUTDOWN_TIMEOUT"),
		},
		Log: Log{Level: r.str("LOG_LEVEL"), Format: r.str("LOG_FORMAT")},
		DB: DB{
			Host:            r.str("DB_HOST"),
			Port:            r.int("DB_PORT"),
			Name:            r.str("DB_NAME"),
			User:            r.str("DB_USER"),
			Password:        r.str("DB_PASSWORD"),
			SSLMode:         r.str("DB_SSLMODE"),
			MaxConns:        r.int("DB_MAX_CONNS"),
			MinConns:        r.int("DB_MIN_CONNS"),
			MaxConnLifetime: r.duration("DB_MAX_CONN_LIFETIME"),
			MaxConnIdleTime: r.duration("DB_MAX_CONN_IDLE_TIME"),
			MigrateOnStart:  r.bool("DB_MIGRATE_ON_START"),
		},
		Redis: Redis{
			Host:         r.str("REDIS_HOST"),
			Port:         r.int("REDIS_PORT"),
			Password:     r.str("REDIS_PASSWORD"),
			DB:           r.int("REDIS_DB"),
			DialTimeout:  r.duration("REDIS_DIAL_TIMEOUT"),
			ReadTimeout:  r.duration("REDIS_READ_TIMEOUT"),
			WriteTimeout: r.duration("REDIS_WRITE_TIMEOUT"),
			PoolSize:     r.int("REDIS_POOL_SIZE"),
		},
		Kafka: Kafka{
			Brokers:           r.list("KAFKA_BROKERS"),
			Version:           r.str("KAFKA_VERSION"),
			ConsumerGroup:     r.str("KAFKA_CONSUMER_GROUP"),
			TopicPartitions:   int32(r.int("KAFKA_TOPIC_PARTITIONS")),
			TopicReplicas:     int16(r.int("KAFKA_TOPIC_REPLICAS")),
			ProduceTimeout:    r.duration("KAFKA_PRODUCE_TIMEOUT"),
			RetryInitial:      r.duration("KAFKA_RETRY_INITIAL"),
			RetryMax:          r.duration("KAFKA_RETRY_MAX"),
			RetryMaxElapsed:   r.duration("KAFKA_RETRY_MAX_ELAPSED"),
			ConsumerEnabled:   r.bool("KAFKA_CONSUMER_ENABLED"),
			DeadLetterEnabled: r.bool("KAFKA_DLT_ENABLED"),
		},
		Outbox: r.relay("OUTBOX_"),
		Inbox:  r.relay("INBOX_"),
		Worker: Worker{PoolSize: r.int("WORKER_POOL_SIZE"), QueueSize: r.int("WORKER_QUEUE_SIZE")},
		Client: Client{
			Timeout:        r.duration("HTTP_CLIENT_TIMEOUT"),
			ConnectTimeout: r.duration("HTTP_CLIENT_CONNECT_TIMEOUT"),
			RandomUserURL:  r.str("RANDOMUSER_SERVICE_URL"),
		},
		JWT: JWT{
			Secret:            r.str("JWT_SECRET"),
			Issuer:            r.str("JWT_ISSUER"),
			TTL:               r.duration("JWT_TTL"),
			DemoIssuerEnabled: r.bool("JWT_DEMO_ISSUER_ENABLED"),
		},
	}
	if r.err != nil {
		return nil, errors.Wrap(r.err, "config")
	}
	return cfg, nil
}

type reader struct {
	v   *viper.Viper
	err error
}

func (r *reader) fail(key string, err error) {
	if r.err == nil {
		r.err = errors.Wrapf(err, "invalid %s=%q", key, r.v.GetString(key))
	}
}

func (r *reader) str(key string) string { return r.v.GetString(key) }

func (r *reader) int(key string) int {
	n, err := castInt(r.v.GetString(key))
	if err != nil {
		r.fail(key, err)
	}
	return n
}

func (r *reader) int64(key string) int64 { return int64(r.int(key)) }

func (r *reader) bool(key string) bool {
	switch strings.ToLower(strings.TrimSpace(r.v.GetString(key))) {
	case "true", "1", "yes", "on":
		return true
	case "false", "0", "no", "off", "":
		return false
	default:
		r.fail(key, errors.New("not a boolean"))
		return false
	}
}

func (r *reader) duration(key string) time.Duration {
	d, err := time.ParseDuration(strings.TrimSpace(r.v.GetString(key)))
	if err != nil {
		r.fail(key, err)
	}
	return d
}

func (r *reader) list(key string) []string {
	var out []string
	for _, s := range strings.Split(r.v.GetString(key), ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func (r *reader) relay(prefix string) Relay {
	return Relay{
		Interval:    r.duration(prefix + "RELAY_INTERVAL"),
		StaleAfter:  r.duration(prefix + "RELAY_STALE_AFTER"),
		BatchSize:   int32(r.int(prefix + "RELAY_BATCH_SIZE")),
		MaxAttempts: int32(r.int(prefix + "RELAY_MAX_ATTEMPTS")),
	}
}

func castInt(s string) (int, error) {
	return strconv.Atoi(strings.TrimSpace(s))
}
