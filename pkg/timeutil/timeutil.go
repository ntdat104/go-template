// Package timeutil formats timestamps for API responses.
package timeutil

import (
	"fmt"
	"time"
	_ "time/tzdata" // embed the tz database so distroless/scratch images can load zones
)

// Layout matches Java's "yyyy-MM-dd HH:mm:ss.SSS".
const Layout = "2006-01-02 15:04:05.000"

var zone = mustZone("Asia/Ho_Chi_Minh")

func mustZone(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// SetZone overrides the display time zone (call once at startup).
func SetZone(name string) error {
	loc, err := time.LoadLocation(name)
	if err != nil {
		return err
	}
	zone = loc
	return nil
}

func Zone() *time.Location { return zone }

func Format(t time.Time) string { return t.In(zone).Format(Layout) }

// TimeAgo renders a humanized relative time ("5 minutes ago" / "5 phút trước").
func TimeAgo(t, now time.Time, lang string) string {
	vi := lang == "vi"
	pick := func(viText, enText string) string {
		if vi {
			return viText
		}
		return enText
	}
	plural := func(n int64, unit string) string {
		if n == 1 {
			return fmt.Sprintf("%d %s ago", n, unit)
		}
		return fmt.Sprintf("%d %ss ago", n, unit)
	}

	seconds := int64(now.Sub(t).Seconds())
	if seconds < 0 {
		abs := -seconds
		switch {
		case abs < 60:
			return pick("vừa xong", "just now")
		case abs < 3600:
			return pick(fmt.Sprintf("%d phút nữa", abs/60), fmt.Sprintf("in %d minutes", abs/60))
		case abs < 86400:
			return pick(fmt.Sprintf("%d giờ nữa", abs/3600), fmt.Sprintf("in %d hours", abs/3600))
		default:
			return pick(fmt.Sprintf("%d ngày nữa", abs/86400), fmt.Sprintf("in %d days", abs/86400))
		}
	}

	minutes, hours, days := seconds/60, seconds/3600, seconds/86400
	switch {
	case seconds < 30:
		return pick("vừa xong", "just now")
	case seconds < 60:
		return pick(fmt.Sprintf("%d giây trước", seconds), fmt.Sprintf("%d seconds ago", seconds))
	case minutes < 60:
		return pick(fmt.Sprintf("%d phút trước", minutes), plural(minutes, "minute"))
	case hours < 24:
		return pick(fmt.Sprintf("%d giờ trước", hours), plural(hours, "hour"))
	case days < 30:
		return pick(fmt.Sprintf("%d ngày trước", days), plural(days, "day"))
	case days/30 < 12:
		return pick(fmt.Sprintf("%d tháng trước", days/30), plural(days/30, "month"))
	default:
		return pick(fmt.Sprintf("%d năm trước", days/365), plural(days/365, "year"))
	}
}
