package timeutil

import (
	"testing"
	"time"
)

func TestTimeAgo(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		ago  time.Duration
		lang string
		want string
	}{
		{10 * time.Second, "en", "just now"},
		{45 * time.Second, "en", "45 seconds ago"},
		{time.Minute, "en", "1 minute ago"},
		{5 * time.Minute, "vi", "5 phút trước"},
		{3 * time.Hour, "en", "3 hours ago"},
		{48 * time.Hour, "vi", "2 ngày trước"},
		{-10 * time.Minute, "en", "in 10 minutes"},
		{400 * 24 * time.Hour, "en", "1 year ago"},
	}
	for _, c := range cases {
		if got := TimeAgo(now.Add(-c.ago), now, c.lang); got != c.want {
			t.Errorf("TimeAgo(-%v, %s) = %q, want %q", c.ago, c.lang, got, c.want)
		}
	}
}

func TestFormat(t *testing.T) {
	ts := time.Date(2026, 1, 1, 0, 0, 0, 123_000_000, time.UTC)
	if got := Format(ts); got != "2026-01-01 07:00:00.123" {
		t.Fatalf("Format() = %q", got)
	}
}
