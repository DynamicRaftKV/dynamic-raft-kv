//go:build !windows

package demo

import "os/exec"

type childGuard struct{}

func newChildGuard() *childGuard     { return &childGuard{} }
func (*childGuard) Attach(*exec.Cmd) {}
func (*childGuard) Close()           {}
