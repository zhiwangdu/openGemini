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

package immutable

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/openGemini/openGemini/lib/config"
	"github.com/openGemini/openGemini/lib/fileops"
	"github.com/openGemini/openGemini/lib/record"
	"github.com/openGemini/openGemini/lib/util"
	"github.com/openGemini/openGemini/lib/util/lifted/vm/protoparser/influx"
	"github.com/stretchr/testify/require"
)

func timeEditFixture(t *testing.T, mode int) (string, map[uint64]*record.Record) {
	t.Helper()
	oldMode := GetChunkMetaCompressMode()
	SetChunkMetaCompressMode(mode)
	defer SetChunkMetaCompressMode(int(oldMode))
	dir := t.TempDir()
	lock := ""
	conf := NewTsStoreConfig()
	conf.maxRowsPerSegment = 8
	conf.maxChunkMetaItemCount = 2
	name := NewTSSPFileName(1, 0, 0, 0, true, &lock)
	b := NewMsBuilder(dir, "mst", &lock, conf, 3, name, 0, nil, 0, config.TSSTORE, nil, 0)
	records := map[uint64]*record.Record{}
	for _, sid := range []uint64{10, 20, 30} {
		r := record.NewRecordBuilder(record.Schemas{
			{Name: "b", Type: influx.Field_Type_Boolean},
			{Name: "f", Type: influx.Field_Type_Float},
			{Name: "i", Type: influx.Field_Type_Int},
			{Name: "s", Type: influx.Field_Type_String},
			{Name: "time", Type: influx.Field_Type_Int},
		})
		for row := 0; row < 17; row++ {
			r.ColVals[0].AppendBoolean(row%2 == 0)
			if row%3 == 0 {
				r.ColVals[1].AppendFloatNull()
			} else {
				r.ColVals[1].AppendFloat(float64(row) + 0.5)
			}
			r.ColVals[2].AppendInteger(int64(row))
			r.ColVals[3].AppendString(fmt.Sprintf("sid=%d row=%d", sid, row))
			r.AppendTime(1_700_000_000_000_000_000 + int64(row)*1_000_000_000)
		}
		require.NoError(t, b.WriteData(sid, r))
		records[sid] = r
	}
	f, err := b.NewTSSPFile(false)
	require.NoError(t, err)
	require.NotNil(t, f)
	namePath := f.Path()
	require.NoError(t, f.Close())
	return namePath, records
}

func TestTSSPTimeEditorRoundTrip(t *testing.T) {
	source, _ := timeEditFixture(t, ChunkMetaCompressNone)
	original, err := os.ReadFile(source)
	require.NoError(t, err)
	info, err := InspectTSSPTime(source, true)
	require.NoError(t, err)
	require.Equal(t, uint8(ChunkMetaCompressNone), info.MetaCodec)
	require.Len(t, info.Chunks, 3)
	require.Greater(t, info.MetaBlocks, 1)
	dest := filepath.Join(t.TempDir(), filepath.Base(source))
	report, err := EditTSSPTime(source, dest, TSSPTimeEdit{SID: 20, Segment: 1, Swap: &[2]int{1, 2}})
	require.NoError(t, err)
	require.Equal(t, 1, report.Chunk)
	require.Equal(t, 2, report.FirstDisorder)
	require.NotEqual(t, report.OldSize, report.NewSize, "edited const-delta segment must change length")
	unchanged, err := os.ReadFile(source)
	require.NoError(t, err)
	require.Equal(t, original, unchanged)
	before, err := parseEditableTSSP(original)
	require.NoError(t, err)
	after, err := loadEditableTSSP(dest)
	require.NoError(t, err)
	require.Equal(t, uint8(0), after.trailer.ChunkMetaCompressFlag)
	for i := range before.chunks {
		for c := range before.chunks[i].colMeta {
			for s, oldSeg := range before.chunks[i].colMeta[c].entries {
				if i == 1 && before.chunks[i].colMeta[c].IsTime() && s == 1 {
					continue
				}
				newSeg := after.chunks[i].colMeta[c].entries[s]
				require.Equal(t, before.data[oldSeg.offset:oldSeg.offset+int64(oldSeg.size)], after.data[newSeg.offset:newSeg.offset+int64(newSeg.size)])
			}
		}
	}
	oldOff, _ := before.trailer.metaIndexOffsetSize()
	newOff, _ := after.trailer.metaIndexOffsetSize()
	require.Equal(t, before.data[oldOff+before.trailer.metaIndexSize:before.footer], after.data[newOff+after.trailer.metaIndexSize:after.footer])
	// Read with the production reader as well as the offline parser.
	lock := ""
	f, err := OpenTSSPFile(dest, &lock, true)
	require.NoError(t, err)
	defer f.Close()
	itr := NewChunkIterator(NewFileIterator(f, CLog))
	itr.WithLog(CLog)
	defer itr.Close()
	n := 0
	for itr.Next() {
		require.Equal(t, slices.Concat(after.times[n]...), itr.merge.Times())
		n++
	}
	require.NoError(t, itr.err)
	require.Equal(t, 3, n)
}

func TestTSSPTimeEditorCorrectTimeDisorder(t *testing.T) {
	source, originals := timeEditFixture(t, ChunkMetaCompressNone)
	dest := filepath.Join(t.TempDir(), filepath.Base(source))
	_, err := EditTSSPTime(source, dest, TSSPTimeEdit{Chunk: 1, Segment: 1, Swap: &[2]int{1, 2}})
	require.NoError(t, err)
	lock := ""
	f, err := OpenTSSPFile(dest, &lock, true)
	require.NoError(t, err)
	defer f.Close()
	conf := config.GetStoreConfig()
	oldCorrect := conf.Compact.CorrectTimeDisorder
	oldStreaming := GetMergeFlag4TsStore()
	defer func() {
		conf.Compact.CorrectTimeDisorder = oldCorrect
		SetMergeFlag4TsStore(oldStreaming)
	}()
	SetMergeFlag4TsStore(util.StreamingCompact)
	conf.Compact.CorrectTimeDisorder = false
	require.False(t, NonStreamingCompaction(FilesInfo{}))
	conf.Compact.CorrectTimeDisorder = true
	require.True(t, NonStreamingCompaction(FilesInfo{}), "correction must override streaming selection")

	makeIterators := func() *ChunkIterators {
		itrs := NewChunkIterators([]TSSPFile{f}, 0, make(chan struct{}), CLog, nil)
		itrs.name = "mst"
		itrs.maxN = 3
		return itrs
	}
	// Negative control proves the file really reaches the compactor unsorted.
	conf.Compact.CorrectTimeDisorder = false
	itrs := makeIterators()
	var tier uint64
	store := NewTableStore(t.TempDir(), &lock, &tier, false, NewTsStoreConfig())
	store.SetImmTableType(config.TSSTORE)
	defer store.Close()
	require.PanicsWithValue(t, "the time column is not ordered", func() {
		_, _ = store.compact(itrs, []TSSPFile{f}, 1, true, CLog)
	})
	itrs.Close()

	conf.Compact.CorrectTimeDisorder = true
	itrs = makeIterators()
	defer itrs.Close()
	// Separate output directory also isolates files left by the negative control.
	store2 := NewTableStore(t.TempDir(), &lock, &tier, false, NewTsStoreConfig())
	store2.SetImmTableType(config.TSSTORE)
	defer store2.Close()
	files, err := store2.compact(itrs, []TSSPFile{f}, 1, true, CLog)
	require.NoError(t, err)
	require.Len(t, files, 1)
	defer mustCloseTsspFiles(files)
	itr := NewChunkIterator(NewFileIterator(files[0], CLog))
	itr.WithLog(CLog)
	defer itr.Close()
	seen := 0
	for itr.Next() {
		seen++
		got := itr.merge
		require.NotPanics(t, func() { record.CheckTimes(got.Times()) })
		want := originals[itr.id]
		require.Equal(t, want.Times(), got.Times())
		// Sorting must move all fields with their edited timestamp, including nulls.
		order := make([]int, 17)
		for i := range order {
			order[i] = i
		}
		if itr.id == 20 {
			order[9], order[10] = order[10], order[9]
		}
		for row, oldRow := range order {
			for c := 0; c < len(want.Schema)-1; c++ {
				typ := want.Schema[c].Type
				var expected, actual record.ColVal
				expected.AppendColVal(&want.ColVals[c], typ, oldRow, oldRow+1)
				actual.AppendColVal(&got.ColVals[c], typ, row, row+1)
				require.Equal(t, expected.Val, actual.Val)
				require.Equal(t, expected.NilCount, actual.NilCount)
			}
		}
	}
	require.NoError(t, itr.err)
	require.Equal(t, 3, seen)
	// The persisted output must also reopen through production metadata APIs.
	require.NoError(t, files[0].LoadComponents())
	idx, err := files[0].MetaIndexAt(0)
	require.NoError(t, err)
	metas, err := files[0].ReadChunkMetaData(0, idx, nil, fileops.IO_PRIORITY_NORMAL)
	require.NoError(t, err)
	require.NotEmpty(t, metas)
}

func TestTSSPTimeEditorRejectsInvalidEdits(t *testing.T) {
	source, _ := timeEditFixture(t, ChunkMetaCompressNone)
	for _, edit := range []TSSPTimeEdit{
		{Chunk: -1, Reverse: true}, {SID: 99, Reverse: true}, {Segment: -1, Reverse: true},
		{Segment: 3, Reverse: true}, {Swap: &[2]int{-1, 2}}, {Swap: &[2]int{0, 8}},
		{Swap: &[2]int{0, 0}}, {Reverse: true, Swap: &[2]int{1, 2}}, {},
		{Times: []int64{1, 2}}, {Segment: 2, Reverse: true},
	} {
		dest := filepath.Join(t.TempDir(), "bad.tssp")
		_, err := EditTSSPTime(source, dest, edit)
		require.Error(t, err)
		_, err = os.Stat(dest)
		require.True(t, os.IsNotExist(err))
	}
	original, err := os.ReadFile(source)
	require.NoError(t, err)
	_, err = EditTSSPTime(source, source, TSSPTimeEdit{Reverse: true})
	require.Error(t, err)
	data, err := os.ReadFile(source)
	require.NoError(t, err)
	require.Equal(t, original, data)
	info, err := InspectTSSPTime(source, true)
	require.NoError(t, err)
	reversed := slices.Clone(info.Chunks[0].Segments[0].Times)
	slices.Reverse(reversed)
	for _, edit := range []TSSPTimeEdit{{Reverse: true}, {Times: reversed}} {
		report, err := EditTSSPTime(source, filepath.Join(t.TempDir(), "edited.tssp"), edit)
		require.NoError(t, err)
		require.Equal(t, reversed, report.After)
	}
	// CRC damage and truncated input are errors, never partially published files.
	for _, cut := range []int{0, 8, len(original) - 1} {
		_, err := parseEditableTSSP(original[:cut])
		require.Error(t, err)
	}
	damaged := slices.Clone(original)
	damaged[fileHeaderSize+4] ^= 1
	_, err = parseEditableTSSP(damaged)
	require.ErrorContains(t, err, "CRC32 mismatch")
}

func TestTSSPTimeEditorRejectsCompressedChunkMeta(t *testing.T) {
	for mode := ChunkMetaCompressSnappy; mode < ChunkMetaCompressEnd; mode++ {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			source, _ := timeEditFixture(t, mode)
			_, err := InspectTSSPTime(source, false)
			require.ErrorContains(t, err, "ChunkMeta compression must be disabled")
			_, err = EditTSSPTime(source, filepath.Join(t.TempDir(), "edited.tssp"), TSSPTimeEdit{Reverse: true})
			require.ErrorContains(t, err, "ChunkMeta compression must be disabled")
		})
	}
}

// The optional output is a reproducible fixture for exercising the standalone
// CLI; normal tests keep all files under t.TempDir().
func TestTSSPTimeEditorExportFixture(t *testing.T) {
	dir := os.Getenv("TSSP_TIME_EDITOR_FIXTURE_DIR")
	if dir == "" {
		t.Skip("set TSSP_TIME_EDITOR_FIXTURE_DIR to retain a standalone CLI fixture")
	}
	source, _ := timeEditFixture(t, ChunkMetaCompressNone)
	require.NoError(t, os.MkdirAll(dir, 0750))
	data, err := os.ReadFile(source)
	require.NoError(t, err)
	dest := filepath.Join(dir, "00000001-0000-00000000.tssp")
	require.NoError(t, publishTSSPEdit(dest, data))
	t.Logf("fixture: %s", dest)
}
