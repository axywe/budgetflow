//go:build linux || darwin

package cli

import (
	"net"
	"syscall"
)

func socketBufferSizes(conn *net.TCPConn) (send, receive int, err error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var optionErr error
	err = raw.Control(func(fd uintptr) {
		send, optionErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_SNDBUF)
		if optionErr == nil {
			receive, optionErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF)
		}
	})
	if err != nil {
		return 0, 0, err
	}
	return send, receive, optionErr
}
