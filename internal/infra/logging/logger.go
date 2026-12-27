package logging

import (
	"log/slog"
	"os"

	"github.com/SumengQAQ/light-mq/internal/config"
)

func New(level config.Level, format config.Format) *slog.Logger {
	var _level slog.Level

	if err := _level.UnmarshalText([]byte(level)); err != nil {
		panic("can't reach the log level")
	}

	options := &slog.HandlerOptions{
		Level: _level,
	}

	var handler slog.Handler

	switch format {
	case config.JSON:
		handler = slog.NewJSONHandler(
			os.Stdout,
			options,
		)
	case config.TEXT:
		handler = slog.NewTextHandler(
			os.Stdout,
			options,
		)
	}

	return slog.New(handler)
}
