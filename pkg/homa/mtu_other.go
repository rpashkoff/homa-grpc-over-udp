//go:build !darwin

package homa

const (
	MaxPayload  = 4096
	UnschedSize = 65536
	GrantWindow = 65536
)
