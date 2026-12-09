package db

import (
	"encoding/json"
	"time"

	"github.com/ntdat104/go-template/internal/domain"
)

type InboxEvent struct {
	ID               int64              `db:"id"                 json:"id"`
	Code             string             `db:"code"               json:"code"`
	RequestID        string             `db:"request_id"         json:"requestId"`
	Topic            string             `db:"topic"              json:"topic"`
	KafkaPartition   int32              `db:"kafka_partition"    json:"kafkaPartition"`
	KafkaOffset      int64              `db:"kafka_offset"       json:"kafkaOffset"`
	KafkaKey         string             `db:"kafka_key"          json:"kafkaKey"`
	KafkaTimestamp   int64              `db:"kafka_timestamp"    json:"kafkaTimestamp"`
	EventType        domain.EventType   `db:"event_type"         json:"eventType"`
	AggregateCode    string             `db:"aggregate_code"     json:"aggregateCode"`
	AggregateType    string             `db:"aggregate_type"     json:"aggregateType"`
	Payload          json.RawMessage    `db:"payload"            json:"payload"`
	Status           domain.InboxStatus `db:"status"             json:"status"`
	Attempts         int32              `db:"attempts"           json:"attempts"`
	LastError        *string            `db:"last_error"         json:"lastError"`
	ProcessedAt      *time.Time         `db:"processed_at"       json:"processedAt"`
	CreatedBy        string             `db:"created_by"         json:"createdBy"`
	CreatedDate      time.Time          `db:"created_date"       json:"createdDate"`
	LastModifiedBy   *string            `db:"last_modified_by"   json:"lastModifiedBy"`
	LastModifiedDate time.Time          `db:"last_modified_date" json:"lastModifiedDate"`
}

type OutboxEvent struct {
	ID               int64               `db:"id"                 json:"id"`
	Code             string              `db:"code"               json:"code"`
	RequestID        string              `db:"request_id"         json:"requestId"`
	AggregateCode    string              `db:"aggregate_code"     json:"aggregateCode"`
	AggregateType    string              `db:"aggregate_type"     json:"aggregateType"`
	Topic            string              `db:"topic"              json:"topic"`
	EventType        domain.EventType    `db:"event_type"         json:"eventType"`
	Payload          json.RawMessage     `db:"payload"            json:"payload"`
	Status           domain.OutboxStatus `db:"status"             json:"status"`
	Attempts         int32               `db:"attempts"           json:"attempts"`
	LastError        *string             `db:"last_error"         json:"lastError"`
	PublishedAt      *time.Time          `db:"published_at"       json:"publishedAt"`
	CreatedBy        string              `db:"created_by"         json:"createdBy"`
	CreatedDate      time.Time           `db:"created_date"       json:"createdDate"`
	LastModifiedBy   *string             `db:"last_modified_by"   json:"lastModifiedBy"`
	LastModifiedDate time.Time           `db:"last_modified_date" json:"lastModifiedDate"`
}

type Product struct {
	ID               int64       `db:"id"                 json:"id"`
	Code             string      `db:"code"               json:"code"`
	Name             string      `db:"name"               json:"name"`
	Price            json.Number `db:"price"              json:"price"`
	Stock            int32       `db:"stock"              json:"stock"`
	Version          int64       `db:"version"            json:"version"`
	CreatedBy        string      `db:"created_by"         json:"createdBy"`
	CreatedDate      time.Time   `db:"created_date"       json:"createdDate"`
	LastModifiedBy   *string     `db:"last_modified_by"   json:"lastModifiedBy"`
	LastModifiedDate time.Time   `db:"last_modified_date" json:"lastModifiedDate"`
}

type SystemConfiguration struct {
	ID               int64     `db:"id"                 json:"id"`
	Code             string    `db:"code"               json:"code"`
	Name             *string   `db:"name"               json:"name"`
	Value            *string   `db:"value"              json:"value"`
	CreatedBy        string    `db:"created_by"         json:"createdBy"`
	CreatedDate      time.Time `db:"created_date"       json:"createdDate"`
	LastModifiedBy   *string   `db:"last_modified_by"   json:"lastModifiedBy"`
	LastModifiedDate time.Time `db:"last_modified_date" json:"lastModifiedDate"`
}
