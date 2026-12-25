package ondevice

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"

	"golang.org/x/sys/unix"
)

const attemptTimeout = 600 * time.Millisecond

type InterfaceDialer struct {
	access sync.Mutex
	source netip.Addr
}

func (d *InterfaceDialer) Dial(ctx context.Context, port uint16) (net.Conn, error) {
	d.access.Lock()
	preferred := d.source
	d.access.Unlock()
	sources, err := interfaceAddresses()
	if err != nil {
		return nil, err
	}
	if len(sources) == 0 {
		return nil, E.New("ondevice: no locally deliverable IPv4 interface")
	}
	if index := slices.Index(sources, preferred); index > 0 {
		sources = slices.Insert(slices.Delete(sources, index, index+1), 0, preferred)
	}
	loopback, err := net.InterfaceByName("lo0")
	if err != nil {
		return nil, E.Cause(err, "ondevice: find lo0")
	}
	var failures []error
	for _, source := range sources {
		attemptCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		conn, err := dialMapped(attemptCtx, loopback.Index, source, port)
		cancel()
		if err == nil {
			d.access.Lock()
			d.source = source
			d.access.Unlock()
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		failures = append(failures, E.Cause(err, "ondevice: ", source, ":", port))
	}
	return nil, E.Errors(failures...)
}

func (d *InterfaceDialer) Check() error {
	d.access.Lock()
	source := d.source
	d.access.Unlock()
	sources, err := interfaceAddresses()
	if err != nil {
		return err
	}
	if !slices.Contains(sources, source) {
		return E.New("ondevice: the interface with ", source, " is gone")
	}
	return nil
}

// lockdownd accepts peers on the addresses of non-loopback, non-point-to-point,
// non-tunnel and non-cellular interfaces (zhosix/ldprobe 8516a4e,
// poc/LDProbe/ProbeApp.swift).
func interfaceAddresses() ([]netip.Addr, error) {
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, E.Cause(err, "ondevice: read the interfaces")
	}
	interfaces = common.Filter(interfaces, func(it net.Interface) bool {
		return it.Flags&net.FlagUp != 0 && it.Flags&(net.FlagLoopback|net.FlagPointToPoint) == 0 &&
			!strings.HasPrefix(it.Name, "pdp") && !strings.HasPrefix(it.Name, "utun") && !strings.HasPrefix(it.Name, "ipsec")
	})
	slices.SortFunc(interfaces, func(left, right net.Interface) int {
		return cmp.Or(cmp.Compare(interfaceRank(left.Name), interfaceRank(right.Name)), strings.Compare(left.Name, right.Name))
	})
	var result []netip.Addr
	for _, iface := range interfaces {
		addresses, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, address := range addresses {
			prefix, err := netip.ParsePrefix(address.String())
			if err != nil || !prefix.Addr().Is4() || prefix.Addr().IsLinkLocalUnicast() || slices.Contains(result, prefix.Addr()) {
				continue
			}
			result = append(result, prefix.Addr())
		}
	}
	return result, nil
}

func interfaceRank(name string) int {
	switch {
	case name == "en0":
		return 0
	case strings.HasPrefix(name, "bridge"):
		return 1
	default:
		return 2
	}
}

// lockdownd sees the address of the interface as the peer of a dual-stack IPv6
// socket that is bound to lo0 and connects to that address as an IPv4-mapped
// one, which the sandbox rule for the local port 62078 does not match
// (zhosix/ldprobe 8516a4e, poc/LDProbe/ProbeApp.swift).
func dialMapped(ctx context.Context, lo0 int, source netip.Addr, port uint16) (net.Conn, error) {
	fd, err := unix.Socket(unix.AF_INET6, unix.SOCK_STREAM, 0)
	if err != nil {
		return nil, os.NewSyscallError("socket", err)
	}
	open := true
	defer func() {
		if open {
			unix.Close(fd)
		}
	}()
	if err = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_NOSIGPIPE, 1); err != nil {
		return nil, os.NewSyscallError("setsockopt", err)
	}
	if err = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_V6ONLY, 0); err != nil {
		return nil, os.NewSyscallError("setsockopt", err)
	}
	if err = unix.SetsockoptInt(fd, unix.IPPROTO_IPV6, unix.IPV6_BOUND_IF, lo0); err != nil {
		return nil, os.NewSyscallError("setsockopt", err)
	}
	if err = unix.SetNonblock(fd, true); err != nil {
		return nil, os.NewSyscallError("setnonblock", err)
	}
	address := &unix.SockaddrInet6{Port: int(port)}
	address.Addr[10] = 0xff
	address.Addr[11] = 0xff
	copy(address.Addr[12:], source.AsSlice())
	err = unix.Connect(fd, address)
	if err != nil && !errors.Is(err, unix.EINPROGRESS) {
		return nil, os.NewSyscallError("connect", err)
	}
	if errors.Is(err, unix.EINPROGRESS) {
		if err = waitConnect(ctx, fd); err != nil {
			return nil, err
		}
	}
	socketErr, err := unix.GetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_ERROR)
	if err != nil {
		return nil, os.NewSyscallError("getsockopt", err)
	}
	if socketErr != 0 {
		return nil, os.NewSyscallError("connect", unix.Errno(socketErr))
	}
	file := os.NewFile(uintptr(fd), "ondevice")
	open = false
	conn, err := net.FileConn(file)
	_ = file.Close()
	if err != nil {
		return nil, err
	}
	return conn, nil
}

func waitConnect(ctx context.Context, fd int) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		wait := 100 * time.Millisecond
		if deadline, ok := ctx.Deadline(); ok {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return context.DeadlineExceeded
			}
			if remaining < wait {
				wait = remaining
			}
		}
		polled := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLOUT}}
		count, err := unix.Poll(polled, int(wait/time.Millisecond))
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return os.NewSyscallError("poll", err)
		}
		if count > 0 && polled[0].Revents&(unix.POLLERR|unix.POLLHUP|unix.POLLOUT) != 0 {
			return nil
		}
	}
}
