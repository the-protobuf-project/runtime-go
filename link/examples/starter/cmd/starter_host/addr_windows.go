package main

import "syscall"

// addrInUse is the error of a port that another socket holds: WSAEADDRINUSE. The EADDRINUSE of package syscall is another number.
const addrInUse = syscall.Errno(10048)
