//go:build !unix

package cli

import (
	"errors"
	"os"
	"time"
)

func lockMemoryQueueFile(path string) (func(), error) {
	deadline := time.Now().Add(30 * time.Second)
	for {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err == nil {
			_ = f.Close()
			return func() {
				_ = os.Remove(path)
			}, nil
		}
		if !os.IsExist(err) {
			return nil, err
		}
		if time.Now().After(deadline) {
			return nil, errors.New("timed out acquiring local memory queue lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
}
