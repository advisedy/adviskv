package main

import (
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/anishathalye/porcupine"
)

// defaultTimeout 是默认的判定超时。历史越长，判定要搜的排列越多，耗时越久，
// 所以超时得留够；但也不能无限等，不然 CI 会被一段病态历史拖死。
const defaultTimeout = 120 * time.Second

func run(path string, timeout time.Duration) int {
	file, err := os.Open(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	defer file.Close()
	result, counterexample, err := checkHistory(file, timeout)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	fmt.Printf("Porcupine: %s (%s)\n", result, path)
	if counterexample != nil {
		// 判非法时把"没能排进线性化顺序"的操作打出来，不然几万行历史根本没法查。
		fmt.Printf("无法线性化的操作：\n%s", counterexample)
	}
	switch result {
	case porcupine.Ok:
		return 0
	case porcupine.Illegal:
		return 1
	default:
		return 2 // 检查超时，不算通过。
	}
}

func main() {
	if len(os.Args) < 2 || len(os.Args) > 3 {
		fmt.Fprintln(os.Stderr, "usage: kv-history-check <history.jsonl> [timeout_seconds]")
		os.Exit(2)
	}
	timeout := defaultTimeout
	if len(os.Args) == 3 {
		seconds, err := strconv.Atoi(os.Args[2])
		if err != nil || seconds <= 0 {
			fmt.Fprintf(os.Stderr, "invalid timeout: %s\n", os.Args[2])
			os.Exit(2)
		}
		timeout = time.Duration(seconds) * time.Second
	}
	os.Exit(run(os.Args[1], timeout))
}
