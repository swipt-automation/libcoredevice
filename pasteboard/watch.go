package pasteboard

import (
	"context"
	"errors"
	"math"

	E "github.com/sagernet/sing/common/exceptions"
)

const changedNotification = "com.apple.pasteboard.notify.changed"

func (c *Client) Watch(ctx context.Context, changed func(Snapshot)) error {
	ctx, cancel := c.operationContext(ctx)
	defer cancel()
	var last change
	for redialed := false; ; redialed = true {
		var retry bool
		err := c.device.ObserveNotifications(ctx, []string{changedNotification}, func() {
			if redialed {
				c.check(ctx, &last, changed)
				return
			}
			snapshot, err := c.pull(ctx, nil, false)
			if err != nil && !errors.Is(err, ErrRefused) && ctx.Err() == nil {
				c.logger.Warn(E.Cause(err, "read the pasteboard"))
			}
			last = snapshot.change
			retry = true
		}, func(name string) {
			if name == changedNotification {
				retry = true
				c.check(ctx, &last, changed)
			}
		})
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		if !retry {
			return E.Cause(err, "pasteboard: observe changes")
		}
		c.logger.Debug("pasteboard notification proxy connection ended, reconnecting: ", err)
	}
}

func (c *Client) check(ctx context.Context, last *change, changed func(Snapshot)) {
	snapshot, err := c.pull(ctx, &Selection{MaximumSize: math.MaxInt64}, false)
	if errors.Is(err, ErrRefused) {
		c.logger.Debug("the device refused to share a pasteboard change")
		return
	}
	if err != nil {
		if ctx.Err() == nil {
			c.logger.Warn(E.Cause(err, "read the pasteboard after a change"))
		}
		return
	}
	if snapshot.change.equal(*last) {
		return
	}
	*last = snapshot.change
	switch {
	case snapshot.Empty(), c.isOwn(snapshot):
	case snapshot.Concealed():
		c.logger.Debug("not sharing a pasteboard change marked as concealed")
	default:
		changed(snapshot)
	}
}
