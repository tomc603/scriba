package main

import (
	"strings"
	"testing"
	"time"
)

func TestPrintPerformance(t *testing.T) {
	paths := []string{"vol/", "vol2", "vol/nested", "./vol"}
	readers := []*ReaderConfig{
		{ReaderPath: "vol/scriba.0.data", ID: 0, ThroughputBytes: 3 * MiB, ThroughputTime: 2 * time.Second},
		{ReaderPath: "vol/scriba.0.data", ID: 1, ThroughputBytes: MiB, ThroughputTime: time.Second},
		{ReaderPath: "vol/scriba.1.data", ID: 0, ThroughputBytes: MiB, ThroughputTime: 500 * time.Millisecond},
		{ReaderPath: "vol2/scriba.0.data", ThroughputBytes: 6 * MiB, ThroughputTime: time.Second},
		{ReaderPath: "vol/nested/scriba.0.data", ThroughputBytes: 4 * MiB, ThroughputTime: time.Second},
	}
	// Sum the rates before rounding them for display.
	writers := []*WriterConfig{
		{WriterPath: "vol2/scriba.0.data", ID: 0, ThroughputBytes: MiB, ThroughputTime: 3 * time.Second},
		{WriterPath: "vol2/scriba.0.data", ID: 1, ThroughputBytes: MiB, ThroughputTime: 3 * time.Second},
	}
	var out strings.Builder
	printPerformance(&out, paths, readers, writers)
	const want = `Reader performance:
vol/scriba.0.data:
  [0] 1.50 MiB/sec.
  [1] 1.00 MiB/sec.
vol/scriba.1.data:
  [0] 2.00 MiB/sec.
vol2/scriba.0.data:
  [0] 6.00 MiB/sec.
vol/nested/scriba.0.data:
  [0] 4.00 MiB/sec.
vol/: 4.50 MiB/sec.
vol2: 6.00 MiB/sec.
vol/nested: 4.00 MiB/sec.
Read Total: 14.50 MiB/sec.
Writer performance:
vol2/scriba.0.data:
  [0] 0.33 MiB/sec.
  [1] 0.33 MiB/sec.
vol2: 0.67 MiB/sec.
Write Total: 0.67 MiB/sec.
`
	if out.String() != want {
		t.Errorf("unexpected performance report:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestPrintPerformanceDevices(t *testing.T) {
	readers := []*ReaderConfig{
		{ReaderPath: "/dev/zero", ThroughputBytes: MiB, ThroughputTime: time.Second},
	}
	writers := []*WriterConfig{
		{WriterPath: "/dev/null", ID: 0},
		{WriterPath: "/dev/null", ID: 1, ThroughputBytes: 2 * MiB, ThroughputTime: time.Second},
	}
	var out strings.Builder
	printPerformance(&out, []string{"/dev/zero", "/dev/null"}, readers, writers)
	for _, line := range []string{
		"/dev/zero: 1.00 MiB/sec.",
		"[0] n/a",
		"/dev/null: 2.00 MiB/sec.",
		"Write Total: 2.00 MiB/sec.",
	} {
		if !strings.Contains(out.String(), line) {
			t.Errorf("missing %q in report:\n%s", line, out.String())
		}
	}
}

func TestSizeHumanizer(t *testing.T) {
	// Values are humanized to the next magnitude only when it is greater than
	// 1000 or 2014 of the previous magnitude (base 10 or base 2)

	if testVal := humanizeSize(1000, false); testVal != "1000 bytes" {
		t.Errorf("Failed to calculate 1000 bytes. %s", testVal)
	}
	if testVal := humanizeSize(1024, true); testVal != "1024 bytes" {
		t.Errorf("Failed to calculate 1024 bytes. %s", testVal)
	}
	if testVal := humanizeSize(1001, false); testVal != "1.00 KB" {
		t.Errorf("Failed to calculate 1 base 10 kilobyte. %s", testVal)
	}
	if testVal := humanizeSize(1025, true); testVal != "1.00 KB" {
		t.Errorf("Failed to calculate 1 base 2 kilobyte. %s", testVal)
	}
	if testVal := humanizeSize(1000001, false); testVal != "1.00 MB" {
		t.Errorf("Failed to calculate 1 base 2 megabyte. %s", testVal)
	}
	if testVal := humanizeSize(1048577, true); testVal != "1.00 MB" {
		t.Errorf("Failed to calculate 1 base 2 megabyte. %s", testVal)
	}
	if testVal := humanizeSize(1000000001, false); testVal != "1.00 GB" {
		t.Errorf("Failed to calculate 1 base 2 gigabyte. %s", testVal)
	}
	if testVal := humanizeSize(1073741825, true); testVal != "1.00 GB" {
		t.Errorf("Failed to calculate 1 base 2 gigabyte. %s", testVal)
	}
	if testVal := humanizeSize(1000000000001, false); testVal != "1.00 TB" {
		t.Errorf("Failed to calculate 1 base 2 terabyte. %s", testVal)
	}
	if testVal := humanizeSize(1099511627777, true); testVal != "1.00 TB" {
		t.Errorf("Failed to calculate 1 base 2 terabyte. %s", testVal)
	}
}
