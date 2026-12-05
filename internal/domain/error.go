package domain

import "fmt"

type TransferError struct {
	From State
	To   State
	Err  error
}

func (t TransferError) Unwrap() error { return t.Err }

func (t TransferError) Error() string {
	return fmt.Sprintf("transfer error, from: %s, to: %s", t.From, t.To)
}
