package instruments

import (
	"context"
	"time"

	"github.com/sagernet/sing/common"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/internal/dtx"
)

const (
	appStatesService  = "com.apple.instruments.server.services.mobilenotifications"
	deviceInfoService = "com.apple.instruments.server.services.deviceinfo"
)

// appName is the executable's name, and execName the bundle's path as the app
// list reports it (iOS 27.2 24B115).
type AppState struct {
	Name  string
	Path  string
	PID   uint64
	State string
	At    time.Time
}

type AppStates struct {
	eventStream
	states chan AppState
}

func DialAppStates(ctx, owner context.Context, device *coredevice.Device) (*AppStates, error) {
	a := &AppStates{states: make(chan AppState, 64)}
	err := a.open(ctx, owner, device, appStatesService, streamOptions{}, func(event dtx.Event) (any, bool) {
		if event.Selector == "applicationStateNotification:" && len(event.Arguments) > 0 {
			if fields, ok := event.Arguments[0].(map[string]any); ok {
				state := AppState{At: time.Now()}
				state.Name, _ = fields["appName"].(string)
				state.Path, _ = fields["execName"].(string)
				state.State, _ = fields["state_description"].(string)
				state.PID, _ = unsigned(fields["pid"])
				select {
				case a.states <- state:
				default:
				}
			}
		}
		return nil, true
	})
	if err != nil {
		return nil, err
	}
	return a, nil
}

func (a *AppStates) States() <-chan AppState {
	return a.states
}

type DeviceInfo struct {
	conn   *dtx.Conn
	remote *remoteSession
}

func DialDeviceInfo(ctx, owner context.Context, device *coredevice.Device) (*DeviceInfo, error) {
	if client := device.Proxy(); client != nil {
		conn, err := client.Open(ctx, deviceInfoService, nil, nil)
		if err != nil {
			return nil, err
		}
		return &DeviceInfo{remote: newRemoteSession(owner, conn)}, nil
	}
	conn, err := dial(ctx, owner, device, deviceInfoService, nil)
	if err != nil {
		return nil, err
	}
	return &DeviceInfo{conn: conn}, nil
}

// runningProcessWithPid: answers the dictionary runningProcesses lists for
// the process, which holds foregroundRunning when its task is running and
// scheduled and its endowment namespaces hold the one tested
// (DVTInstrumentsFoundation 24B5110a 0x262bdb224, 0x262bdab28..0x262bdab80).
func (d *DeviceInfo) Foreground(ctx context.Context, pid uint64) (bool, error) {
	if d.remote != nil {
		var running bool
		err := d.remote.request(ctx, pid, &running)
		return running, err
	}
	value, err := d.conn.Invoke(ctx, serviceChannel, "runningProcessWithPid:", int64(pid))
	if err != nil {
		return false, E.Cause(err, "instruments: read process ", pid)
	}
	fields, _ := value.(map[string]any)
	running, _ := fields["foregroundRunning"].(bool)
	return running, nil
}

type RunningProcess struct {
	PID        uint64
	BundleID   string
	Foreground bool
}

func (d *DeviceInfo) RunningProcesses(ctx context.Context) ([]RunningProcess, error) {
	if d.remote != nil {
		var processes []RunningProcess
		err := d.remote.request(ctx, nil, &processes)
		return processes, err
	}
	value, err := d.conn.Invoke(ctx, serviceChannel, "runningProcesses")
	if err != nil {
		return nil, E.Cause(err, "instruments: list processes")
	}
	list, _ := value.([]any)
	return common.Map(list, func(item any) RunningProcess {
		fields, _ := item.(map[string]any)
		var process RunningProcess
		process.PID, _ = unsigned(fields["pid"])
		process.BundleID, _ = fields["bundleIdentifier"].(string)
		process.Foreground, _ = fields["foregroundRunning"].(bool)
		return process
	}), nil
}

func (d *DeviceInfo) Err() error {
	if d.remote != nil {
		return context.Cause(d.remote.ctx)
	}
	return d.conn.Err()
}

func (d *DeviceInfo) Close() error {
	if d.remote != nil {
		return d.remote.Close()
	}
	return d.conn.Close()
}

// A process holds foregroundRunning when its task is running and scheduled
// and its endowment namespaces hold the one tested (DVTInstrumentsFoundation
// 24B5110a 0x262bdb224, 0x262bdab28..0x262bdab80). SpringBoard held it
// throughout; an app held it in the app switcher and under Control Center, but
// not under Notification Center, and both apps held it while one replaced the
// other (iOS 27.3 24C5037i).
func ForegroundApps(ctx context.Context, device *coredevice.Device) ([]string, error) {
	info, err := DialDeviceInfo(ctx, ctx, device)
	if err != nil {
		return nil, err
	}
	defer info.Close()
	processes, err := info.RunningProcesses(ctx)
	if err != nil {
		return nil, err
	}
	foreground := common.Filter(processes, func(p RunningProcess) bool { return p.Foreground && p.BundleID != "" })
	return common.Map(foreground, func(p RunningProcess) string { return p.BundleID }), nil
}
