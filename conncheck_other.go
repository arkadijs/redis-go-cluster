//go:build !unix

package redis

import "net"

// connCheck is a no-op where a non-blocking socket read is not available; a dead pooled connection is then
// only noticed when the command fails.
func connCheck(net.Conn) error { return nil }
