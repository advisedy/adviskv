package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/anishathalye/porcupine"
)

type historyRow struct {
	Client   int     `json:"client"`
	Op       string  `json:"op"`
	Key      string  `json:"key"`
	Input    *string `json:"input"`
	Output   *string `json:"output"`
	Result   string  `json:"result"`
	CallNS   int64   `json:"call_ns"`
	ReturnNS int64   `json:"return_ns"`
	Status   int     `json:"status_code"`
}

func (r historyRow) validate() error {
	if r.Client < 0 || r.Key == "" || r.CallNS <= 0 || r.ReturnNS < r.CallNS {
		return fmt.Errorf("invalid client, key, or operation interval")
	}
	switch r.Op {
	case "put":
		if r.Input != nil && r.Output == nil && (r.Result == "ok" || r.Result == "unknown") {
			return nil
		}
	case "get":
		if r.Input == nil &&
			((r.Result == "ok" && r.Output != nil) ||
				((r.Result == "not_found" || r.Result == "unavailable") && r.Output == nil)) {
			return nil
		}
	}
	return fmt.Errorf("unexpected %s result %q (SDK status %d) or missing/invalid value", r.Op, r.Result, r.Status)
}

type register struct {
	present bool
	value   string
}

type keyValue struct{ key, value string }

var kvModel = porcupine.NondeterministicModel{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := make(map[string][]porcupine.Operation)
		for _, op := range history {
			key := op.Input.(historyRow).Key
			byKey[key] = append(byKey[key], op)
		}
		partitions := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			partitions = append(partitions, ops)
		}
		return partitions
	},
	Init: func() []any { return []any{register{}} }, // 用例从空表开始，没有没录下来的写入。
	Step: func(state, input, output any) []any {
		s, r := state.(register), input.(historyRow)
		if r.Op == "put" {
			next := register{present: true, value: *r.Input}
			if output == "unknown" {
				return []any{s, next} // 可以没发生，也可以生效一次。
			}
			return []any{next}
		}
		if (output == "not_found" && !s.present) || (output == "ok" && s.present && *r.Output == s.value) {
			return []any{s}
		}
		return nil
	},
}

// OperationSummary 概括一条操作，定位问题的时候用。
type OperationSummary struct {
	Client   int
	Op       string
	Key      string
	Value    string
	Result   string
	CallNS   int64
	ReturnNS int64
}

func (s OperationSummary) String() string {
	return fmt.Sprintf("client=%d %s key=%s value=%q result=%s call=%d return=%d",
		s.Client, s.Op, s.Key, s.Value, s.Result, s.CallNS, s.ReturnNS)
}

// PartitionCulprit 是一个 key 分区里没能被线性化的操作。
type PartitionCulprit struct {
	Key        string
	OpCount    int
	Linearized int                // 最长线性化前缀覆盖了多少条操作
	Culprits   []OperationSummary // 没能排进这个前缀的操作
	Prefix     []OperationSummary // 最长线性化前缀的最后几条，看得到搜索停在哪
}

// Counterexample 汇总所有分区的"罪魁祸首"，让非法历史能定位到具体操作。
type Counterexample struct {
	Partitions []PartitionCulprit
}

func (c *Counterexample) String() string {
	out := "（同一次判定里，后面的操作多半是被第一条牵连的，不一定都是独立的 bug）\n"
	for _, partition := range c.Partitions {
		out += fmt.Sprintf("  key=%s ops=%d，搜索最多排到 %d 条就断了\n",
			partition.Key, partition.OpCount, partition.Linearized)
		for i, culprit := range partition.Culprits {
			if i >= 8 {
				out += fmt.Sprintf("    ... 还有 %d 条排不进去\n", len(partition.Culprits)-i)
				break
			}
			out += fmt.Sprintf("    [排不进去] %s\n", culprit)
		}
		if len(partition.Prefix) > 0 {
			out += "    [搜索停住时，线性化前缀的尾部]\n"
			for _, op := range partition.Prefix {
				out += fmt.Sprintf("      %s\n", op)
			}
		}
	}
	return out
}

type opKey struct {
	client int
	call   int64
}

func summarize(op porcupine.Operation) OperationSummary {
	row := op.Input.(historyRow)
	summary := OperationSummary{
		Client: row.Client, Op: row.Op, Key: row.Key, Result: row.Result,
		CallNS: row.CallNS, ReturnNS: row.ReturnNS,
	}
	if row.Op == "put" && row.Input != nil {
		summary.Value = *row.Input
	} else if row.Op == "get" && row.Output != nil {
		summary.Value = *row.Output
	}
	return summary
}

// buildCounterexample 找出历史里"没能排进线性化顺序"的操作。
// Porcupine 判 Illegal 的时候，搜索会停在某个死胡同：某个 key 分区里剩下的操作再也排不下去了。
// Porcupine 会把每个分区搜到的最长线性化前缀留下来：能完整线性化的分区，前缀就是全部操作；
// 排不下去的分区，前缀短于分区里的操作数，剩下的就是排不进去的那些。
func buildCounterexample(info porcupine.LinearizationInfo, history []porcupine.Operation) *Counterexample {
	// 历史按 key 归拢。
	byKey := make(map[string][]porcupine.Operation)
	for _, op := range history {
		row := op.Input.(historyRow)
		byKey[row.Key] = append(byKey[row.Key], op)
	}
	counterexample := &Counterexample{}
	for _, sequences := range info.PartialLinearizationsOperations() {
		if len(sequences) == 0 {
			continue
		}
		// 挑最长的那条前缀：搜索在这条分支上走得最远。
		best := sequences[0]
		for _, sequence := range sequences {
			if len(sequence) > len(best) {
				best = sequence
			}
		}
		key := best[0].Input.(historyRow).Key
		inPrefix := make(map[opKey]bool, len(best))
		for _, op := range best {
			inPrefix[opKey{op.ClientId, op.Call}] = true
		}
		var culprits []OperationSummary
		for _, op := range byKey[key] {
			if !inPrefix[opKey{op.ClientId, op.Call}] {
				culprits = append(culprits, summarize(op))
			}
		}
		if len(culprits) == 0 {
			// 这个 key 能被完整线性化，不是问题所在。
			continue
		}
		prefix := make([]OperationSummary, 0, 3)
		for i := len(best) - 3; i < len(best); i++ {
			if i >= 0 {
				prefix = append(prefix, summarize(best[i]))
			}
		}
		counterexample.Partitions = append(counterexample.Partitions, PartitionCulprit{
			Key: key, OpCount: len(byKey[key]), Linearized: len(best),
			Culprits: culprits, Prefix: prefix,
		})
	}
	if len(counterexample.Partitions) == 0 {
		return nil
	}
	// 分区顺序取决于 map 遍历，是随机的；排一下让输出稳定，方便比对。
	sort.Slice(counterexample.Partitions, func(i, j int) bool {
		return counterexample.Partitions[i].Key < counterexample.Partitions[j].Key
	})
	return counterexample
}

func checkHistory(input io.Reader, timeout time.Duration) (porcupine.CheckResult, *Counterexample, error) {
	var history []porcupine.Operation
	var end int64
	// 只有 GET 读到过这个值，才需要考虑未确认的 PUT 生效；
	// 否则总能选「未生效」，剪掉无用的组合搜索。
	observed := make(map[keyValue]bool)
	scanner := bufio.NewScanner(input)
	for line := 1; scanner.Scan(); line++ {
		var row historyRow
		if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
			return porcupine.Unknown, nil, fmt.Errorf("line %d: %w", line, err)
		}
		if err := row.validate(); err != nil {
			return porcupine.Unknown, nil, fmt.Errorf("line %d: %w", line, err)
		}
		end = max(end, row.ReturnNS)
		if row.Op == "get" && row.Result == "ok" {
			observed[keyValue{row.Key, *row.Output}] = true
		}
		if row.Result != "unavailable" {
			history = append(history, porcupine.Operation{
				ClientId: row.Client, Input: row, Output: row.Result, Call: row.CallNS, Return: row.ReturnNS,
			})
		}
	}
	if err := scanner.Err(); err != nil {
		return porcupine.Unknown, nil, err
	}
	checkable := history[:0]
	for _, op := range history {
		if op.Output == "unknown" {
			row := op.Input.(historyRow)
			produced := keyValue{row.Key, *row.Input}
			if !observed[produced] {
				continue
			}
			// SDK 返回 UNKNOWN 不是服务端完成的证据。在这段观测历史里，它可能在之后才提交。
			op.Return = end
		}
		checkable = append(checkable, op)
	}
	if len(checkable) == 0 {
		return porcupine.Unknown, nil, fmt.Errorf("history contains no checkable operations")
	}
	// 用 Verbose 版本，多算一份"能排进线性化顺序的操作"，非法时才能定位到具体操作。
	result, info := porcupine.CheckOperationsVerbose(kvModel.ToModel(), checkable, timeout)
	if result != porcupine.Illegal {
		return result, nil, nil
	}
	return result, buildCounterexample(info, checkable), nil
}
