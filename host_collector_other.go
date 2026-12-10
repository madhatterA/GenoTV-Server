//go:build !linux && !darwin

package main

import "time"

type platformHostState struct{}

func (c *hostCollector) readPlatformSample(_ time.Time) hostSample {
	return hostSample{}
}
