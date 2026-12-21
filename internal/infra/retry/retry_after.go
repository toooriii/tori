package retry

import (
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func RetryAfter(value string, now time.Time) *time.Duration {
	value = strings.TrimSpace(value)

	if value == "" {
		return nil
	}

	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 || seconds > math.MaxInt64/int64(time.Second) {
			return nil
		}

		delay := time.Duration(seconds) * time.Second
		return &delay
	}

	date, err := http.ParseTime(value)
	if err != nil {
		return nil
	}

	delay := max(date.Sub(now), 0)

	return &delay
}
