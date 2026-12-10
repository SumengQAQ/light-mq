package config

import "time"

const MaxRetry = 3

var Permanent = time.Unix(0, 0)

var PendingTimeout = time.Minute
var UnreachedTimeout = 30 * time.Second
