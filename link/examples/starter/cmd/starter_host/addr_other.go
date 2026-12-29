//go:build !windows

package main

import "syscall"

// addrInUse is the error of a port that another socket holds.
const addrInUse = syscall.EADDRINUSE
