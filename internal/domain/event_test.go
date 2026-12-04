package domain

import "testing"

func TestIsComplete(t *testing.T) {
	tests := []struct {
		name   string
		events []Event
		want   bool
	}{
		{
			name: "完整事件组",
			events: []Event{
				{Seq: 1},
				{Seq: 2},
				{Seq: 3, End: true},
			},
			want: true,
		},
		{
			name: "缺少中间序号",
			events: []Event{
				{Seq: 1},
				{Seq: 3, End: true},
			},
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsComplete(tt.events); got != tt.want {
				t.Fatalf("IsComplete() = %v, want %v", got, tt.want)
			}
		})
	}
}
