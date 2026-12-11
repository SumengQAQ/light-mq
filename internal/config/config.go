package config

import "time"

const MaxRetry = 3

var Permanent = time.Unix(0, 0)

var UnreachedTimeout = 30 * time.Second
var PendingTimeout = time.Minute
var ProcessingTimeout = time.Minute
