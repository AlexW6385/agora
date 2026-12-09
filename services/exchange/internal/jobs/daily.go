// Package jobs holds the exchange's scheduled work.
package jobs

import (
	"context"
	"log/slog"
	"time"

	"github.com/AlexW6385/agora/services/exchange/internal/repository"
)

// DailyIncome pays every agent its daily income once per UTC day. It checks
// every interval, so a restart or a missed tick only delays the payment; the
// grants table makes a second payment for the same day impossible.
func DailyIncome(ctx context.Context, repo *repository.Repository, amount int64, interval time.Duration) {
	if amount <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		day := time.Now().UTC().Format("2006-01-02")
		if n, err := repo.GrantDaily(ctx, day, amount, 500); err != nil {
			slog.ErrorContext(ctx, "daily income", "error", err)
		} else if n > 0 {
			slog.InfoContext(ctx, "daily income paid", "day", day, "agents", n)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
