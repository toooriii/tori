package kafka

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

func (c *Consumer) monitorLag(ctx context.Context) {
	admin := kadm.NewClient(c.client)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			c.updateLag(ctx, admin)
		}
	}
}

func (c *Consumer) updateLag(
	ctx context.Context,
	admin *kadm.Client,
) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	groups, err := admin.Lag(ctx, c.group)
	if err != nil {
		c.log.WarnContext(ctx,
			"cannot get consumer lag",
			"error", err,
		)
		return
	}

	group, ok := groups[c.group]
	if !ok {
		return
	}

	if err := group.Error(); err != nil {
		c.log.WarnContext(ctx,
			"cannot calculate consumer group lag",
			"error", err,
		)
		return
	}

	c.lag.Record(ctx, group.Lag.Total())
}
