//go:build !windows

package demo

import (
	"os"
	"syscall"
)

func lockLocalFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}
