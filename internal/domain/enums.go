package domain

import "slices"

type EventType string

const (
	EventSystemConfigurationCreated EventType = "SYSTEM_CONFIGURATION_CREATED"
)

func (e EventType) IsValid() bool {
	return slices.Contains(eventTypes, e)
}

var eventTypes = []EventType{EventSystemConfigurationCreated}

type OutboxStatus string

const (
	OutboxPending   OutboxStatus = "PENDING"
	OutboxSending   OutboxStatus = "SENDING"
	OutboxPublished OutboxStatus = "PUBLISHED"
	OutboxFailed    OutboxStatus = "FAILED"
)

type InboxStatus string

const (
	InboxPending    InboxStatus = "PENDING"
	InboxProcessing InboxStatus = "PROCESSING"
	InboxSuccess    InboxStatus = "SUCCESS"
	InboxFailed     InboxStatus = "FAILED"
)

type SessionChannel string

const (
	ChannelMobile SessionChannel = "MOBILE"
	ChannelWeb    SessionChannel = "WEB"
	ChannelAPI    SessionChannel = "API"
	ChannelSDK    SessionChannel = "SDK"
)

func (c SessionChannel) IsValid() bool {
	switch c {
	case ChannelMobile, ChannelWeb, ChannelAPI, ChannelSDK:
		return true
	}
	return false
}

type LockStrategy string

const (
	LockOptimistic  LockStrategy = "OPTIMISTIC"
	LockDistributed LockStrategy = "DISTRIBUTED"
)

func (s LockStrategy) IsValid() bool {
	return s == LockOptimistic || s == LockDistributed
}
