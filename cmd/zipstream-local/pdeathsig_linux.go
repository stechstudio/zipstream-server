package main

import "syscall"

// workerAttr asks Linux to SIGTERM a worker when the thread that started it
// exits. Workers are started from one locked thread that lives as long as the
// parent, so in practice that's when the parent dies.
func workerAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Pdeathsig: syscall.SIGTERM}
}
