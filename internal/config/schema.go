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
	Gateway  GatewayConfig  `toml:"gateway"`
}

type ServerConfig struct {
	MaxRetry int      `toml:"max_retry"`
	QueueNum int      `toml:"queue_num"`
	Hosts    []string `toml:"hosts"`
	// APIToken 非空时，/events 和 /results 要求 Authorization: Bearer <token>。
	APIToken            string   `toml:"api_token"`
	MaxRequestBodyBytes int64    `toml:"max_request_body_bytes"`
	ReadHeaderTimeout   Duration `toml:"read_header_timeout"`
	ReadTimeout         Duration `toml:"read_timeout"`
	WriteTimeout        Duration `toml:"write_timeout"`
	IdleTimeout         Duration `toml:"idle_timeout"`
	ShutdownTimeout     Duration `toml:"shutdown_timeout"`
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

type GatewayConfig struct {
	RequestTimeout   Duration `toml:"request_timeout"`
	MaxResponseBytes int64    `toml:"max_response_bytes"`
}
