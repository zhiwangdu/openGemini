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

package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/openGemini/openGemini/engine/immutable"
	"github.com/openGemini/openGemini/lib/config"
	"github.com/openGemini/openGemini/lib/record"
	"github.com/openGemini/openGemini/lib/util/lifted/vm/protoparser/influx"
	"github.com/stretchr/testify/require"
)

func TestTSSPCLIRoundTrip(t *testing.T) {
	lock := ""
	oldMode := immutable.GetChunkMetaCompressMode()
	immutable.SetChunkMetaCompressMode(immutable.ChunkMetaCompressNone)
	defer immutable.SetChunkMetaCompressMode(int(oldMode))
	b := immutable.NewMsBuilder(t.TempDir(), "mst", &lock, immutable.NewTsStoreConfig(), 1,
		immutable.NewTSSPFileName(1, 0, 0, 0, true, &lock), 0, nil, 0, config.TSSTORE, nil, 0)
	r := record.NewRecordBuilder(record.Schemas{
		{Name: "value", Type: influx.Field_Type_Int}, {Name: "time", Type: influx.Field_Type_Int},
	})
	r.ColVals[0].AppendIntegers(1, 2, 3, 4)
	r.AppendTime(100, 200, 300, 400)
	require.NoError(t, b.WriteData(42, r))
	f, err := b.NewTSSPFile(false)
	require.NoError(t, err)
	source := f.Path()
	require.NoError(t, f.Close())
	var stdout, stderr bytes.Buffer
	require.NoError(t, run([]string{"inspect", "-in", source, "-values"}, &stdout, &stderr))
	var before immutable.TSSPTimeFileInfo
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &before))
	require.Equal(t, []int64{100, 200, 300, 400}, before.Chunks[0].Segments[0].Times)

	dest := filepath.Join(t.TempDir(), filepath.Base(source))
	stdout.Reset()
	require.NoError(t, run([]string{"edit-time", "-in", source, "-out", dest, "-sid", "42", "-swap", "1,2"}, &stdout, &stderr))
	var result immutable.TSSPTimeEditResult
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &result))
	require.Equal(t, []int64{100, 300, 200, 400}, result.After)
	stdout.Reset()
	require.NoError(t, run([]string{"inspect", "-in", dest, "-values"}, &stdout, &stderr))
	var after immutable.TSSPTimeFileInfo
	require.NoError(t, json.Unmarshal(stdout.Bytes(), &after))
	require.Equal(t, result.After, after.Chunks[0].Segments[0].Times)
	require.Equal(t, 2, after.Chunks[0].Segments[0].FirstDisorder)
	// An existing destination must not be clobbered by a subsequent edit.
	require.Error(t, run([]string{"edit-time", "-in", source, "-out", dest, "-chunk", "0", "-reverse"}, &stdout, &stderr))
}

func TestTSSPCLIInvalidSelection(t *testing.T) {
	for _, args := range [][]string{
		{}, {"unknown"}, {"inspect"}, {"inspect", "-in", "unused", "extra"},
		{"edit-time", "-in", "unused", "-out", "unused", "-reverse"},
		{"edit-time", "-in", "unused", "-out", "unused", "-chunk", "0", "-sid", "1", "-reverse"},
		{"edit-time", "-in", "unused", "-out", "unused", "-chunk", "-1", "-reverse"},
		{"edit-time", "-in", "unused", "-out", "unused", "-sid", "0", "-reverse"},
		{"edit-time", "-in", "unused", "-out", "unused", "-chunk", "0", "-swap", "1"},
		{"edit-time", "-in", "unused", "-out", "unused", "-chunk", "0", "-times", "bad"},
	} {
		var stdout, stderr bytes.Buffer
		require.Error(t, run(args, &stdout, &stderr))
		require.Empty(t, stdout.String())
	}
}
