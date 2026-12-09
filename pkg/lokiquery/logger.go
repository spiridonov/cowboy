package lokiquery

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
)

// GoKitLogger makes a go-kit logger, which is what Loki's code logs with, of a slog logger, which is what the rest of Cowboy uses. The level
// and the message go to slog's own fields and the other pairs are attributes.
func GoKitLogger(l *slog.Logger) log.Logger {
	return log.LoggerFunc(func(kv ...any) error {
		lvl := slog.LevelInfo
		msg := ""
		var attrs []any
		for i := 0; i+1 < len(kv); i += 2 {
			k, v := fmt.Sprint(kv[i]), kv[i+1]
			switch {
			case k == "msg":
				msg = fmt.Sprint(v)
			case k == "level":
				switch v {
				case level.DebugValue():
					lvl = slog.LevelDebug
				case level.WarnValue():
					lvl = slog.LevelWarn
				case level.ErrorValue():
					lvl = slog.LevelError
				}
			default:
				attrs = append(attrs, k, v)
			}
		}
		l.Log(context.Background(), lvl, msg, attrs...)
		return nil
	})
}
