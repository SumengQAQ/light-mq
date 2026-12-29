package subscription

import (
	"context"
	"regexp"
	"slices"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
)

type Rule struct {
	QueueIDs []types.QueueID
	Regexp   *regexp.Regexp
}

func (s Rule) canClaim(queueID types.QueueID, groupName types.GroupName) bool {
	return slices.Contains(s.QueueIDs, queueID) && s.Regexp.MatchString(string(groupName))
}

type HandlerSubscription struct {
	Rule
	Send func(context.Context, []byte) error
}

func (s HandlerSubscription) CanClaim(queueID types.QueueID, groupName types.GroupName) bool {
	return s.Rule.canClaim(queueID, groupName)
}
