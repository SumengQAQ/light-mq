package config

import (
	"time"
)

type Duration time.Duration

func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(string(b))
	if err != nil {
		return err
	}

	*d = Duration(v)
	return nil
}

type Config struct {
	Server   ServerConfig   `toml:"server"`
	Database DatabaseConfig `toml:"database"`
	Event    EventConfig    `toml:"event"`
	Timeout  TimeoutConfig  `toml:"timeout"`
	Logging  LoggingConfig  `toml:"logging"`
}

type ServerConfig struct {
	MaxRetry int      `toml:"max_retry"`
	QueueNum int      `toml:"queue_num"`
	Hosts    []string `toml:"hosts"`
}

type DatabaseConfig struct {
	Driver          string   `toml:"driver"`
	DSN             string   `toml:"dsn"`
	MaxOpenConns    int      `toml:"max_open_conns"`
	MaxIdleConns    int      `toml:"max_idle_conns"`
	ConnMaxLifetime Duration `toml:"conn_max_lifetime"`
	ConnMaxIdleTime Duration `toml:"conn_max_idle_time"`
	ConnectTimeout  Duration `toml:"connect_timeout"`
}

type EventConfig struct {
	MaxPayloadSize int `toml:"max_payload_size"`
	MaxGroupSize   int `toml:"max_group_size"`
}

type TimeoutConfig struct {
	Unreached    Duration `toml:"unreached"`
	Pending      Duration `toml:"pending"`
	Processing   Duration `toml:"processing"`
	ScanInterval Duration `toml:"scan_interval"`
	BatchSize    int      `toml:"batch_size"`
}

type LoggingConfig struct {
	Level  string `toml:"level"`
	Format string `toml:"format"`
}
