package domain

import (
	"time"

	"github.com/ntdat104/go-template/pkg/retry"
)

const (
	SystemActor = "system"

	ServiceName    = "template"
	ServiceVersion = "1.0.0"

	TopicTemplateEvents = "template.events"

	AggregateSystemConfiguration = "SystemConfiguration"
)

const CacheScopeGlobal = "global"

var (
	CacheUser    = CacheEntity{Name: "user", TTL: 600 * time.Second}
	CacheSetting = CacheEntity{Name: "setting", TTL: 300 * time.Second}
)

type CacheEntity struct {
	Name string
	TTL  time.Duration
}

const (
	LockResourceProduct = "product"
	LockProductWait     = 3000 * time.Millisecond
)

var OptimisticLockRetry = retry.Policy{
	MaxRetries: 5,
	Delay:      20 * time.Millisecond,
	Jitter:     10 * time.Millisecond,
	Multiplier: 2,
	MaxDelay:   200 * time.Millisecond,
}
