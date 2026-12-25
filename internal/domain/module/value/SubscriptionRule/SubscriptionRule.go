package SubscriptionRule

import (
	"regexp"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

type SubscriptionRule struct {
	QueueIDs []types.QueueID
	Regexp   *regexp.Regexp
}
