package clock

import "time"

// Clock is the time source injected into the limiter core and gateway.
type Clock interface {
	Now() time.Time
}

// System is the production clock backed by time.Now.
type System struct{}

func (System) Now() time.Time { return time.Now() }
