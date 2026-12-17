//go:build darwin

package homa

const (
	MaxPayload  = 8800  // Fits under macOS net.inet.udp.maxdgram (9216B); 4KB JSON becomes 1 single packet
	UnschedSize = 70400 // 8 x 8800B
	GrantWindow = 70400
)
