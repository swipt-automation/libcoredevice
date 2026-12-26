package housearrest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	E "github.com/sagernet/sing/common/exceptions"
	"github.com/swipt-automation/libcoredevice"
	"github.com/swipt-automation/libcoredevice/afc"
	"github.com/swipt-automation/libcoredevice/internal/plistconn"
)

const Service = "com.apple.mobile.house_arrest"

var ErrRefused = E.New("house_arrest refused to open the container")

// UseContainer opens the data container of an app. VendContainer answers
// InstallationLookupFailed for an app without a validated provisioning
// profile, and for one signed by an enterprise (iOS 27.3 24C5037i,
// mobile_house_arrest).
//
// go-ios speaks AFC on the connection once VendContainer answers Complete,
// and calls what it reaches the full app container (go-ios 63c0d57,
// ios/house_arrest/house_arrest.go:30, 42-44, 98-100).
func UseContainer(ctx context.Context, device *coredevice.Device, bundleID string, use func(files *afc.Client) error) error {
	return vend(ctx, device, "VendContainer", bundleID, use)
}

// UseDocuments opens only Documents, of an app with UIFileSharingEnabled
// (iOS 27.3 24C5037i, mobile_house_arrest).
func UseDocuments(ctx context.Context, device *coredevice.Device, bundleID string, use func(files *afc.Client) error) error {
	return vend(ctx, device, "VendDocuments", bundleID, use)
}

// mobile_house_arrest serves AFC at once, answers Complete only a second later
// and an error right away (iOS 27.3 24C5037i, 0x1000011ac..0x100001264). An
// error was lost in some of the attempts when AFC packets were already on
// their way (iOS 27.4 24D5036l), so a connection that ends without an answer is
// followed by a request on its own.
func vend(ctx context.Context, device *coredevice.Device, command, bundleID string, use func(files *afc.Client) error) error {
	request := vendRequest{command, bundleID}
	conn, err := request.open(ctx, device)
	if err != nil {
		return E.Cause(err, "house_arrest: ", command, " of ", bundleID)
	}
	err = use(afc.NewBeforeReply(conn, func(reader io.Reader) error {
		var reply map[string]any
		err := plistconn.Read(reader, &reply)
		if err != nil {
			return err
		}
		return refusal(reply, command, bundleID)
	}))
	conn.Close()
	if err == nil || ctx.Err() != nil || errors.Is(err, ErrRefused) {
		return err
	}
	if _, answered := errors.AsType[afc.StatusError](err); answered {
		return err
	}
	raw, dialErr := request.open(ctx, device)
	if dialErr != nil {
		return err
	}
	defer raw.Close()
	var reply map[string]any
	if replyErr := plistconn.New(raw).Receive(ctx, &reply); replyErr == nil {
		if refused := refusal(reply, command, bundleID); refused != nil {
			return refused
		}
	}
	return err
}

func VendContainer(ctx context.Context, conn net.Conn, bundleID string) error {
	const command = "VendContainer"
	var reply map[string]any
	err := plistconn.New(conn).Request(ctx, map[string]any{"Command": command, "Identifier": bundleID}, &reply)
	if err != nil {
		return E.Cause(err, "house_arrest: ", command, " of ", bundleID)
	}
	return refusal(reply, command, bundleID)
}

func refusal(reply map[string]any, command, bundleID string) error {
	if reply["Status"] == "Complete" {
		return nil
	}
	return E.Extend(ErrRefused, command, " of ", bundleID, ": ", fmt.Sprint(reply["Error"]))
}
