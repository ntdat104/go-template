// Package domain contains the core business types. It must not import infrastructure packages.
package domain

import "slices"

// EventType is the type of a domain event exchanged through the outbox/inbox.
type EventType string

const (
	EventSystemConfigurationCreated EventType = "SYSTEM_CONFIGURATION_CREATED"
)

func (e EventType) IsValid() bool {
	return slices.Contains(eventTypes, e)
}

var eventTypes = []EventType{EventSystemConfigurationCreated}

// OutboxStatus is the lifecycle of an outgoing event.
type OutboxStatus string

const (
	OutboxPending   OutboxStatus = "PENDING"
	OutboxSending   OutboxStatus = "SENDING"
	OutboxPublished OutboxStatus = "PUBLISHED"
	OutboxFailed    OutboxStatus = "FAILED"
)

// InboxStatus is the lifecycle of an incoming event.
type InboxStatus string

const (
	InboxPending    InboxStatus = "PENDING"
	InboxProcessing InboxStatus = "PROCESSING"
	InboxSuccess    InboxStatus = "SUCCESS"
	InboxFailed     InboxStatus = "FAILED"
)

// SessionChannel is the channel a session originates from.
type SessionChannel string

const (
	ChannelMobile SessionChannel = "MOBILE"
	ChannelWeb    SessionChannel = "WEB"
	ChannelAPI    SessionChannel = "API"
	ChannelSDK    SessionChannel = "SDK"
)

// IsValid is used by the `enum` validation tag.
func (c SessionChannel) IsValid() bool {
	switch c {
	case ChannelMobile, ChannelWeb, ChannelAPI, ChannelSDK:
		return true
	}
	return false
}
