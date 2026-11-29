// Package procstat measures this process's CPU use. Calibration
// (internal/calibrate) and workers (internal/worker) both measure through
// it, so the CPU a worker reports during a run is the same quantity the
// calibrated VALID bound was set against (design.md §5, §9).
//
// CPU percent is user plus system time divided by elapsed monotonic time ×
// GOMAXPROCS. It covers the whole process: the engine, the Kafka and NATS
// clients and the garbage collector.
package procstat
