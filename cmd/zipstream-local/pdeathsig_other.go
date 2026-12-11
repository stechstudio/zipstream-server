//go:build !linux

package main

import "syscall"

// workerAttr is empty off Linux; workers poll for their parent instead.
func workerAttr() *syscall.SysProcAttr { return nil }
