package dto

type SubscriptionDTO struct {
	QueueIDs   []string `json:"queue_ids"`
	Pattern    string   `json:"pattern"`
	HandlerURL string   `json:"handler_url"`
}
