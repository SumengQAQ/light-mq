package primary_key

import (
	"sync"
	"time"

	"github.com/SumengQAQ/light-mq/internal/domain/module/value/types"
	"github.com/SumengQAQ/light-mq/internal/domain/port"
	"github.com/bwmarrin/snowflake"
)

type Snowflake struct {
	node *snowflake.Node
	once sync.Once
}

var _ port.RetrievePrimaryKey = (*Snowflake)(nil)

func (s *Snowflake) Get() types.EventID {
	// 省位数、延寿命：雪花算法给时间戳只留了 41 位，能存的最大毫秒数是 2⁴¹-1（约 69.7 年）
	// 算相对差值：如果不设起点，直接存从 1970-01-01 算起的 Unix 时间戳，到 2039 年这 41 位就会溢出用完
	s.once.Do(func() {
		epoch, err := time.Parse("2006-01-02", "2026-01-01")
		if err != nil {
			panic(err)
		}
		snowflake.Epoch = epoch.UnixMilli()
		node, err := snowflake.NewNode(1)
		if err != nil {
			panic(err)
		}
		s.node = node
	})
	return types.EventID(s.node.Generate().String())
}
