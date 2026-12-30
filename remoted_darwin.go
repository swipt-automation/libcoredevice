//go:build darwin && cgo

package coredevice

/*
#cgo LDFLAGS: -framework CoreFoundation -framework Security
#include <CoreFoundation/CoreFoundation.h>
#include <dispatch/dispatch.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <xpc/xpc.h>

typedef xpc_connection_t (*remoted_mach_fn)(const char *, dispatch_queue_t, uint64_t);

// xpc_connection_create_mach_service is marked unavailable in the iOS SDK headers
// but is exported by libxpc at runtime.
static xpc_connection_t remoted_connect(int *read_fd_out, char **err_out) {
	remoted_mach_fn create_mach = (remoted_mach_fn)dlsym(RTLD_DEFAULT, "xpc_connection_create_mach_service");
	if (!create_mach) {
		*err_out = strdup("xpc_connection_create_mach_service unavailable");
		return NULL;
	}
	int fds[2];
	if (pipe(fds) != 0) {
		*err_out = strdup(strerror(errno));
		return NULL;
	}
	fcntl(fds[0], F_SETFD, FD_CLOEXEC);
	fcntl(fds[1], F_SETFD, FD_CLOEXEC);
	fcntl(fds[1], F_SETFL, O_NONBLOCK);
	fcntl(fds[1], F_SETNOSIGPIPE, 1);

	dispatch_queue_t queue = dispatch_queue_create("com.swipt.libcoredevice.remoted", DISPATCH_QUEUE_SERIAL);
	if (!queue) {
		close(fds[0]);
		close(fds[1]);
		*err_out = strdup("dispatch_queue_create failed");
		return NULL;
	}
	xpc_connection_t conn = create_mach("com.apple.remoted.coredevice", queue, XPC_CONNECTION_MACH_SERVICE_PRIVILEGED);
	dispatch_release(queue);
	if (!conn) {
		close(fds[0]);
		close(fds[1]);
		*err_out = strdup("xpc_connection_create_mach_service failed");
		return NULL;
	}

	__block int write_fd = fds[1];
	xpc_connection_set_event_handler(conn, ^(xpc_object_t event) {
		if (xpc_get_type(event) != XPC_TYPE_ERROR) {
			return;
		}
		if (write_fd >= 0) {
			const char *desc = xpc_dictionary_get_string(event, XPC_ERROR_KEY_DESCRIPTION);
			if (desc) {
				(void)write(write_fd, desc, strlen(desc));
			}
			close(write_fd);
			write_fd = -1;
		}
	});
	xpc_connection_resume(conn);
	*read_fd_out = fds[0];
	return conn;
}

static int remoted_add_listener(xpc_connection_t conn, const char *iface, char **device_out, uint16_t *port_out, char **err_out) {
	xpc_object_t req = xpc_dictionary_create(NULL, NULL, 0);
	xpc_dictionary_set_string(req, "cmd", "add_listener_device");
	xpc_dictionary_set_string(req, "interface_name", iface);
	xpc_object_t rep = xpc_connection_send_message_with_reply_sync(conn, req);
	xpc_release(req);

	if (xpc_get_type(rep) == XPC_TYPE_ERROR) {
		const char *desc = xpc_dictionary_get_string(rep, XPC_ERROR_KEY_DESCRIPTION);
		*err_out = strdup(desc ? desc : "XPC error");
		xpc_release(rep);
		return -1;
	}
	if (xpc_get_type(rep) != XPC_TYPE_DICTIONARY) {
		*err_out = strdup("unexpected XPC reply type");
		xpc_release(rep);
		return -1;
	}
	const char *result = xpc_dictionary_get_string(rep, "result");
	const char *device = xpc_dictionary_get_string(rep, "device_name");
	uint64_t port = xpc_dictionary_get_uint64(rep, "listener_port");
	if (!result || strcmp(result, "OK") != 0 || !device || port == 0 || port > 65535) {
		char *desc = xpc_copy_description(rep);
		*err_out = desc ? desc : strdup("add_listener_device failed");
		xpc_release(rep);
		return -1;
	}
	*device_out = strdup(device);
	*port_out = (uint16_t)port;
	xpc_release(rep);
	return 0;
}

static void remoted_remove_device(xpc_connection_t conn, const char *device) {
	xpc_object_t req = xpc_dictionary_create(NULL, NULL, 0);
	xpc_dictionary_set_string(req, "cmd", "remove_device");
	xpc_dictionary_set_string(req, "device_name", device);
	xpc_object_t rep = xpc_connection_send_message_with_reply_sync(conn, req);
	xpc_release(req);
	if (rep) {
		xpc_release(rep);
	}
}

static void remoted_cancel(xpc_connection_t conn) {
	xpc_connection_cancel(conn);
}

static void remoted_release(xpc_connection_t conn) {
	xpc_release(conn);
}

typedef void *(*sec_task_self_fn)(CFAllocatorRef);
typedef CFTypeRef (*sec_task_entitlement_fn)(void *, CFStringRef, CFErrorRef *);

static int remoted_has_entitlement(void) {
	sec_task_self_fn create_self = (sec_task_self_fn)dlsym(RTLD_DEFAULT, "SecTaskCreateFromSelf");
	sec_task_entitlement_fn copy_value = (sec_task_entitlement_fn)dlsym(RTLD_DEFAULT, "SecTaskCopyValueForEntitlement");
	if (!create_self || !copy_value) {
		return 0;
	}
	void *task = create_self(NULL);
	if (!task) {
		return 0;
	}
	CFTypeRef value = copy_value(task, CFSTR("com.apple.private.remoted.coredevice"), NULL);
	CFRelease(task);
	if (!value) {
		return 0;
	}
	int allowed = CFGetTypeID(value) == CFBooleanGetTypeID() && CFBooleanGetValue((CFBooleanRef)value);
	CFRelease(value);
	return allowed;
}
*/
import "C"

import (
	"cmp"
	"context"
	"io"
	"net"
	"net/netip"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"unsafe"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/logger"
	"github.com/swipt-automation/libcoredevice/internal/tunnel"
)

// remoted exposes com.apple.remoted.coredevice to clients holding
// com.apple.private.remoted.coredevice. add_listener_device on lo0 creates an
// IPv6 RSD listener and binds advertised RemoteServices on fe80::1%lo0; remoted
// removes the device on remove_device or when the XPC connection closes (iOS
// 17.3.1 21D61, remoted 0x1000067a4, 0x100006c48..0x100007a20; iOS 27.3
// 24C5037i, remoted 0x100006c00, 0x100007084..0x1000079e0).
const remotedInterface = "lo0"

var remotedAddress = netip.MustParseAddr("fe80::1%lo0")

type remotedSession struct {
	cancelAccess sync.Mutex
	conn         C.xpc_connection_t
	deviceName   string
	closed       atomic.Bool
	closeOnce    sync.Once
	done         chan struct{}
	err          error
}

func HasRemotedEntitlement() bool {
	return C.remoted_has_entitlement() != 0
}

func DialRemoted(ctx context.Context, options RemotedOptions) (*Transport, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var (
		readFD C.int
		cErr   *C.char
	)
	conn := C.remoted_connect(&readFD, &cErr)
	if conn == nil {
		errMsg := C.GoString(cErr)
		C.free(unsafe.Pointer(cErr))
		return nil, E.New("remoted: ", errMsg)
	}
	_ = syscall.SetNonblock(int(readFD), true)
	pipeFile := os.NewFile(uintptr(readFD), "remoted")
	session := &remotedSession{
		conn: conn,
		done: make(chan struct{}),
	}
	go session.watch(pipeFile)

	stop := context.AfterFunc(ctx, func() {
		session.cancelAccess.Lock()
		if session.conn != nil {
			C.remoted_cancel(session.conn)
		}
		session.cancelAccess.Unlock()
	})
	cIface := C.CString(remotedInterface)
	var (
		cDevice *C.char
		cPort   C.uint16_t
	)
	rc := C.remoted_add_listener(conn, cIface, &cDevice, &cPort, &cErr)
	C.free(unsafe.Pointer(cIface))
	stop()

	if rc != 0 {
		errMsg := C.GoString(cErr)
		C.free(unsafe.Pointer(cErr))
		_ = session.Close()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, E.New("remoted: add listener: ", errMsg)
	}
	session.deviceName = C.GoString(cDevice)
	C.free(unsafe.Pointer(cDevice))
	if err := ctx.Err(); err != nil {
		_ = session.Close()
		return nil, err
	}

	log := cmp.Or(options.Logger, logger.NOP())
	log.Debug("remoted listener ", session.deviceName, " on ", remotedAddress, ":", uint16(cPort))
	return &Transport{
		direct: &directTransport{
			address: remotedAddress,
			rsdPort: uint16(cPort),
		},
		session:    session,
		mtu:        tunnel.DefaultMTU,
		clientName: options.ClientName,
		identity:   handshakeIdentity(options.ClientName, ""),
		logger:     log,
	}, nil
}

func (s *remotedSession) watch(pipeFile *os.File) {
	data, _ := io.ReadAll(pipeFile)
	_ = pipeFile.Close()
	if s.closed.Load() {
		s.err = net.ErrClosed
	} else if message := strings.TrimSpace(string(data)); message != "" {
		s.err = E.New("remoted: ", message)
	} else {
		s.err = net.ErrClosed
	}
	close(s.done)
}

func (s *remotedSession) Wait() error {
	<-s.done
	return s.err
}

func (s *remotedSession) Close() error {
	s.closeOnce.Do(func() {
		s.closed.Store(true)
		s.cancelAccess.Lock()
		conn := s.conn
		s.conn = nil
		s.cancelAccess.Unlock()
		if conn == nil {
			return
		}
		if s.deviceName != "" {
			select {
			case <-s.done:
			default:
				cDevice := C.CString(s.deviceName)
				C.remoted_remove_device(conn, cDevice)
				C.free(unsafe.Pointer(cDevice))
			}
		}
		C.remoted_cancel(conn)
		C.remoted_release(conn)
		<-s.done
	})
	return nil
}
