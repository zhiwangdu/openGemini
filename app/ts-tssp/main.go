// Copyright 2026 Huawei Cloud Computing Technologies Co., Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// ts-tssp inspects and edits offline TSSTORE TSSP time columns.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/openGemini/openGemini/engine/immutable"
)

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "ts-tssp:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: ts-tssp inspect -in FILE [-values] | edit-time -in FILE -out NEW_FILE (-chunk N | -sid ID) [-segment N] (-swap I,J | -reverse | -times NS,...)")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	in := fs.String("in", "", "offline attached TSSTORE v2 TSSP file")
	var result interface{}
	switch args[0] {
	case "inspect":
		values := fs.Bool("values", false, "include all timestamps in nanoseconds")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if *in == "" || fs.NArg() != 0 {
			return fmt.Errorf("inspect requires -in FILE and no positional arguments")
		}
		info, err := immutable.InspectTSSPTime(*in, *values)
		if err != nil {
			return err
		}
		result = info
	case "edit-time":
		out := fs.String("out", "", "new output file; existing paths are never overwritten")
		chunk := fs.Int("chunk", -1, "zero-based ChunkMeta index across all metadata blocks")
		sid := fs.Uint64("sid", 0, "series ID (alternative to -chunk)")
		segment := fs.Int("segment", 0, "zero-based time segment within the selected ChunkMeta")
		swap := fs.String("swap", "", "two zero-based row indexes within the segment, e.g. 1,2")
		reverse := fs.Bool("reverse", false, "reverse timestamps within the segment")
		times := fs.String("times", "", "replacement timestamp permutation as comma-separated int64 nanoseconds")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		selected := map[string]bool{}
		fs.Visit(func(f *flag.Flag) { selected[f.Name] = true })
		if *in == "" || *out == "" || fs.NArg() != 0 || selected["chunk"] == selected["sid"] ||
			(selected["chunk"] && *chunk < 0) || (selected["sid"] && *sid == 0) {
			return fmt.Errorf("edit-time requires -in, -out and exactly one of -chunk N (N >= 0) or -sid ID (ID > 0)")
		}
		edit := immutable.TSSPTimeEdit{Chunk: *chunk, SID: *sid, Segment: *segment, Reverse: *reverse}
		if selected["swap"] {
			parts := strings.Split(*swap, ",")
			if len(parts) != 2 {
				return fmt.Errorf("-swap requires two row indexes: I,J")
			}
			pair := [2]int{}
			for i := range pair {
				v, err := strconv.Atoi(strings.TrimSpace(parts[i]))
				if err != nil {
					return fmt.Errorf("invalid swap index: %w", err)
				}
				pair[i] = v
			}
			edit.Swap = &pair
		}
		if selected["times"] {
			for _, s := range strings.Split(*times, ",") {
				v, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
				if err != nil {
					return fmt.Errorf("invalid timestamp: %w", err)
				}
				edit.Times = append(edit.Times, v)
			}
		}
		report, err := immutable.EditTSSPTime(*in, *out, edit)
		if err != nil {
			return err
		}
		result = report
	default:
		return fmt.Errorf("unknown command %q; use inspect or edit-time", args[0])
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
