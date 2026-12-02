package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

func TestCheckHistory(t *testing.T) {
	const (
		putA           = `{"client":0,"op":"put","key":"k","input":"a","result":"ok","call_ns":1,"return_ns":2}`
		getA           = `{"client":1,"op":"get","key":"k","output":"a","result":"ok","call_ns":5,"return_ns":6}`
		getMissing     = `{"client":1,"op":"get","key":"k","result":"not_found","call_ns":5,"return_ns":6}`
		getNew         = `{"client":1,"op":"get","key":"k","output":"b","result":"ok","call_ns":7,"return_ns":8}`
		putUnknown     = `{"client":0,"op":"put","key":"k","input":"b","result":"unknown","call_ns":3,"return_ns":4}`
		getOtherKey    = `{"client":1,"op":"get","key":"other","result":"not_found","call_ns":3,"return_ns":4}`
		getUnavailable = `{"client":1,"op":"get","key":"k","result":"unavailable","call_ns":3,"return_ns":4}`
	)
	for _, tc := range []struct {
		name string
		rows []string
		want porcupine.CheckResult
	}{
		{"acknowledged value", []string{putA, getA}, porcupine.Ok},
		{"lost acknowledged value", []string{putA, getMissing}, porcupine.Illegal},
		{"genuinely absent key", []string{getMissing}, porcupine.Ok},
		{"independent keys", []string{putA, getOtherKey}, porcupine.Ok},
		{"pending write can take effect after SDK timeout", []string{putA, putUnknown, getA, getNew}, porcupine.Ok},
		{"pending write need not take effect", []string{putA, putUnknown, getA}, porcupine.Ok},
		{"cannot go back to old value after observing a pending write", []string{putA, putUnknown, getNew,
			`{"client":1,"op":"get","key":"k","output":"a","result":"ok","call_ns":11,"return_ns":12}`,
		}, porcupine.Illegal},
		{"cannot read from a later invocation", []string{
			`{"client":1,"op":"get","key":"k","output":"a","result":"ok","call_ns":1,"return_ns":2}`,
			`{"client":0,"op":"put","key":"k","input":"a","result":"unknown","call_ns":3,"return_ns":4}`,
		}, porcupine.Illegal},
		{"unavailable read does not report a value", []string{putA, getUnavailable, getA}, porcupine.Ok},
		{"file order is not operation order", []string{getA, putA}, porcupine.Ok},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, _, err := checkHistory(strings.NewReader(strings.Join(tc.rows, "\n")), time.Second)
			if err != nil || got != tc.want {
				t.Fatalf("got (%v, %v), want (%v, nil)", got, err, tc.want)
			}
		})
	}
}

func TestRejectUncheckableHistory(t *testing.T) {
	for _, tc := range []struct{ name, history string }{
		{"empty", ""},
		{"truncated", `{"op":"put"`},
		{"missing read value", `{"client":1,"op":"get","key":"k","result":"ok","call_ns":1,"return_ns":2}`},
		{"unexpected SDK error", `{"client":1,"op":"get","key":"k","result":"error","call_ns":1,"return_ns":2}`},
		{"uncertain write cannot be ignored", `{"client":0,"op":"put","key":"k","input":"a","result":"unavailable","call_ns":1,"return_ns":2}`},
		{"no observations", `{"client":1,"op":"get","key":"k","result":"unavailable","call_ns":1,"return_ns":2}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := checkHistory(strings.NewReader(tc.history), time.Second); err == nil {
				t.Fatal("invalid history was accepted")
			}
		})
	}
}

func TestUnobservedPendingWritesDoNotHideInvalidRead(t *testing.T) {
	var history strings.Builder
	for i := 1; i <= 64; i++ {
		fmt.Fprintf(&history, `{"client":0,"op":"put","key":"k","input":"v%d","result":"unknown","call_ns":%d,"return_ns":%d}`+"\n", i, 2*i, 2*i+1)
	}
	history.WriteString(`{"client":1,"op":"get","key":"k","output":"never-written","result":"ok","call_ns":200,"return_ns":201}`)
	got, _, err := checkHistory(strings.NewReader(history.String()), time.Second)
	if err != nil || got != porcupine.Illegal {
		t.Fatalf("got (%v, %v), want (Illegal, nil)", got, err)
	}
}

func TestIllegalHistoryReportsCounterexample(t *testing.T) {
	// 两个并发写的值，两个先后发生的读读到了不同的值：无论怎么排都排不出合法顺序。
	rows := []string{
		`{"client":0,"op":"put","key":"k","input":"v1","result":"ok","call_ns":1,"return_ns":2}`,
		`{"client":2,"op":"put","key":"k","input":"v2","result":"ok","call_ns":1,"return_ns":2}`,
		`{"client":1,"op":"get","key":"k","output":"v1","result":"ok","call_ns":3,"return_ns":4}`,
		`{"client":3,"op":"get","key":"k","output":"v2","result":"ok","call_ns":3,"return_ns":4}`,
	}
	got, counterexample, err := checkHistory(strings.NewReader(strings.Join(rows, "\n")), time.Second)
	if err != nil || got != porcupine.Illegal {
		t.Fatalf("got (%v, %v), want (Illegal, nil)", got, err)
	}
	if counterexample == nil || len(counterexample.Partitions) == 0 {
		t.Fatal("illegal history did not report a counterexample")
	}
	partition := counterexample.Partitions[0]
	if partition.Key != "k" || partition.OpCount != 4 {
		t.Fatalf("unexpected partition: %+v", partition)
	}
	if len(partition.Culprits) == 0 {
		t.Fatal("counterexample did not point at any operation")
	}
}
