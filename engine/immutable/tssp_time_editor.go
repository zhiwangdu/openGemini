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
	"bytes"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/openGemini/openGemini/lib/encoding"
	"github.com/openGemini/openGemini/lib/numberenc"
	"github.com/openGemini/openGemini/lib/record"
)

// TSSPTimeEdit describes an offline fault-injection edit. Chunk and Segment are
// zero-based. A nonzero SID selects by series ID instead of Chunk. Times, when
// provided, must be a permutation of the original segment (nanoseconds).
// Only timestamps move; field values stay in their original rows.
type TSSPTimeEdit struct {
	Chunk   int
	SID     uint64
	Segment int
	Swap    *[2]int
	Reverse bool
	Times   []int64
}

type TSSPTimeSegmentInfo struct {
	Segment       int     `json:"segment"`
	Offset        int64   `json:"offset"`
	Size          uint32  `json:"size"`
	Rows          int     `json:"rows"`
	Min           int64   `json:"min"`
	Max           int64   `json:"max"`
	FirstDisorder int     `json:"first_disorder"` // right row of the first descent; -1 if sorted
	Times         []int64 `json:"times,omitempty"`
}

type TSSPTimeChunkInfo struct {
	Chunk    int                   `json:"chunk"`
	SID      uint64                `json:"sid"`
	Offset   int64                 `json:"offset"`
	Size     uint32                `json:"size"`
	Columns  []string              `json:"columns"`
	Segments []TSSPTimeSegmentInfo `json:"segments"`
}

type TSSPTimeFileInfo struct {
	Version       uint64              `json:"version"`
	Measurement   string              `json:"measurement"`
	FileSize      int                 `json:"file_size"`
	DataSize      int64               `json:"data_size"`
	ChunkMetaSize int64               `json:"chunk_meta_size"`
	MetaBlocks    int                 `json:"meta_blocks"`
	MetaCodec     uint8               `json:"chunk_meta_codec"`
	TrailerOffset int64               `json:"trailer_offset"`
	Chunks        []TSSPTimeChunkInfo `json:"chunks"`
}

type TSSPTimeEditResult struct {
	Chunk         int     `json:"chunk"`
	SID           uint64  `json:"sid"`
	Segment       int     `json:"segment"`
	Before        []int64 `json:"before"`
	After         []int64 `json:"after"`
	OldSize       int     `json:"old_file_size"`
	NewSize       int     `json:"new_file_size"`
	FirstDisorder int     `json:"first_disorder"`
}

type editableTSSP struct {
	data    []byte
	trailer Trailer
	blocks  []MetaIndex
	chunks  []ChunkMeta
	times   [][][]int64
	footer  int64
}

// InspectTSSPTime reads a local attached TSSTORE v2 file with uncompressed
// ChunkMeta, verifies column CRCs, decodes every time segment and reports its
// physical layout. It does not open a database or populate the engine's caches.
func InspectTSSPTime(name string, values bool) (*TSSPTimeFileInfo, error) {
	f, err := loadEditableTSSP(name)
	if err != nil {
		return nil, err
	}
	info := &TSSPTimeFileInfo{
		Version: version, Measurement: string(f.trailer.name), FileSize: len(f.data),
		DataSize: f.trailer.dataSize, ChunkMetaSize: f.trailer.indexSize,
		MetaBlocks: len(f.blocks), MetaCodec: f.trailer.ChunkMetaCompressFlag, TrailerOffset: f.footer,
	}
	for i := range f.chunks {
		cm := &f.chunks[i]
		c := TSSPTimeChunkInfo{Chunk: i, SID: cm.sid, Offset: cm.offset, Size: cm.size}
		for _, col := range cm.colMeta {
			c.Columns = append(c.Columns, col.name)
		}
		for j, seg := range cm.timeMeta().entries {
			ts := f.times[i][j]
			s := TSSPTimeSegmentInfo{Segment: j, Offset: seg.offset, Size: seg.size,
				Rows: len(ts), Min: cm.timeRange[j][0], Max: cm.timeRange[j][1], FirstDisorder: firstTimeDescent(ts)}
			if values {
				s.Times = ts
			}
			c.Segments = append(c.Segments, s)
		}
		info.Chunks = append(info.Chunks, c)
	}
	return info, nil
}

// EditTSSPTime writes a new file, refusing to overwrite any existing path.
// Input files must be offline copies. The whole file is held in memory.
// ChunkMeta compression must be disabled; data columns other than
// the selected time segment remain byte-for-byte identical. Preaggregates of
// the selected chunk are rebuilt because min/max field timestamps may change.
func EditTSSPTime(input, output string, edit TSSPTimeEdit) (result *TSSPTimeEditResult, err error) {
	// Non-time codecs also assume engine-generated data. No output is
	// published until decoding, rewriting and verification have succeeded.
	defer func() {
		if p := recover(); p != nil {
			result, err = nil, fmt.Errorf("cannot edit invalid TSSP encoding: %v", p)
		}
	}()
	f, err := loadEditableTSSP(input)
	if err != nil {
		return nil, err
	}
	i := edit.Chunk
	if edit.SID != 0 {
		i = -1
		for j := range f.chunks {
			if f.chunks[j].sid == edit.SID {
				i = j
				break
			}
		}
	}
	if i < 0 || i >= len(f.chunks) {
		return nil, fmt.Errorf("chunk not found: chunk=%d sid=%d", edit.Chunk, edit.SID)
	}
	if edit.Segment < 0 || edit.Segment >= len(f.times[i]) {
		return nil, fmt.Errorf("segment %d out of range", edit.Segment)
	}
	before := slices.Clone(f.times[i][edit.Segment])
	after, err := permuteTSSPTime(before, edit)
	if err != nil {
		return nil, err
	}
	f.times[i][edit.Segment] = after
	if err := f.rebuildTimePreAgg(i); err != nil {
		return nil, err
	}
	data, err := f.rewriteTime(i, edit.Segment)
	if err != nil {
		return nil, err
	}
	verified, err := parseEditableTSSP(data)
	if err != nil {
		return nil, fmt.Errorf("verify output: %w", err)
	}
	for c := range f.times {
		for s := range f.times[c] {
			if !slices.Equal(f.times[c][s], verified.times[c][s]) {
				return nil, fmt.Errorf("verify output: time mismatch at chunk %d segment %d", c, s)
			}
		}
	}
	if err := publishTSSPEdit(output, data); err != nil {
		return nil, err
	}
	return &TSSPTimeEditResult{Chunk: i, SID: f.chunks[i].sid, Segment: edit.Segment,
		Before: before, After: after, OldSize: len(f.data), NewSize: len(data), FirstDisorder: firstTimeDescent(after)}, nil
}

func firstTimeDescent(times []int64) int {
	for i := 1; i < len(times); i++ {
		if times[i] < times[i-1] {
			return i
		}
	}
	return -1
}

func permuteTSSPTime(before []int64, edit TSSPTimeEdit) ([]int64, error) {
	n := 0
	after := slices.Clone(before)
	if edit.Swap != nil {
		n++
		a, b := edit.Swap[0], edit.Swap[1]
		if a < 0 || b < 0 || a >= len(after) || b >= len(after) {
			return nil, fmt.Errorf("swap row out of range [0,%d)", len(after))
		}
		after[a], after[b] = after[b], after[a]
	}
	if edit.Reverse {
		n++
		slices.Reverse(after)
	}
	if edit.Times != nil {
		n++
		after = slices.Clone(edit.Times)
	}
	if n != 1 {
		return nil, fmt.Errorf("specify exactly one of swap, reverse or times")
	}
	a, b := slices.Clone(before), slices.Clone(after)
	slices.Sort(a)
	slices.Sort(b)
	if !slices.Equal(a, b) {
		return nil, fmt.Errorf("replacement times must be a permutation of the original segment")
	}
	if slices.Equal(before, after) {
		return nil, fmt.Errorf("edit would not change any timestamp")
	}
	return after, nil
}

func loadEditableTSSP(name string) (*editableTSSP, error) {
	data, err := os.ReadFile(name)
	if err != nil {
		return nil, err
	}
	return parseEditableTSSP(data)
}

func parseEditableTSSP(data []byte) (result *editableTSSP, err error) {
	// Existing codecs assume engine-generated input; turn malformed-file bounds
	// panics into a diagnostic at this offline tool boundary.
	defer func() {
		if p := recover(); p != nil {
			result, err = nil, fmt.Errorf("invalid TSSP encoding: %v", p)
		}
	}()
	if len(data) < fileHeaderSize+8 || string(data[:len(tableMagic)]) != tableMagic {
		return nil, fmt.Errorf("not an attached TSSP file (missing 53ac2021 header)")
	}
	if v := numberenc.UnmarshalUint64(data[len(tableMagic):]); v != version {
		return nil, fmt.Errorf("unsupported TSSP version %d; expected %d", v, version)
	}
	f := &editableTSSP{data: data, footer: numberenc.UnmarshalInt64(data[len(data)-8:])}
	if f.footer < int64(fileHeaderSize) || f.footer > int64(len(data)-8) {
		return nil, fmt.Errorf("invalid trailer offset %d", f.footer)
	}
	left, err := f.trailer.Unmarshal(data[f.footer : len(data)-8])
	if err != nil || len(left) != 0 {
		return nil, fmt.Errorf("invalid trailer: remaining=%d error=%v", len(left), err)
	}
	tr := &f.trailer
	if tr.ChunkMetaCompressFlag != ChunkMetaCompressNone {
		return nil, fmt.Errorf("ChunkMeta compression must be disabled (mode=0); file uses mode=%d", tr.ChunkMetaCompressFlag)
	}
	end := int64(fileHeaderSize)
	for _, size := range []int64{tr.dataSize, tr.indexSize, tr.metaIndexSize, tr.bloomSize, tr.idTimeSize} {
		if size < 0 || size > f.footer-end {
			return nil, fmt.Errorf("invalid section size %d", size)
		}
		end += size
	}
	if tr.dataOffset != int64(fileHeaderSize) || end != f.footer || tr.metaIndexItemNum <= 0 ||
		tr.metaIndexItemNum > tr.metaIndexSize/40 || tr.metaIndexSize != tr.metaIndexItemNum*40 {
		return nil, fmt.Errorf("inconsistent TSSP sections")
	}
	metaStart, metaSize := tr.metaOffsetSize()
	indexStart, _ := tr.metaIndexOffsetSize()
	metaEnd := metaStart + metaSize
	for p := indexStart; p < indexStart+tr.metaIndexSize; p += 40 {
		var idx MetaIndex
		if _, err := idx.unmarshal(data[p : p+40]); err != nil {
			return nil, err
		}
		if idx.offset != metaStart || int64(idx.size) > metaEnd-metaStart || idx.size == 0 || idx.count == 0 {
			return nil, fmt.Errorf("invalid ChunkMeta block at %d", idx.offset)
		}
		block := data[idx.offset : idx.offset+int64(idx.size)]
		body, offsets, err := chunkMetaDataAndOffsets(block, idx.count)
		if err != nil {
			return nil, err
		}
		for j, start := range offsets {
			stop := uint32(len(body))
			if j+1 < len(offsets) {
				stop = offsets[j+1]
			}
			if (j == 0 && start != 0) || start >= stop || int64(stop) > int64(len(body)) {
				return nil, fmt.Errorf("invalid ChunkMeta offset table")
			}
			var cm ChunkMeta
			raw := body[start:stop]
			// Bound counts before the engine decoder allocates its slices.
			if len(raw) < 28 {
				return nil, fmt.Errorf("truncated ChunkMeta header")
			}
			columns := uint64(numberenc.UnmarshalUint32(raw[20:]))
			segments := uint64(numberenc.UnmarshalUint32(raw[24:]))
			if segments == 0 || segments > uint64(len(raw)-28)/16 || columns < 2 ||
				columns > (uint64(len(raw)-28)-16*segments)/(5+12*segments) {
				return nil, fmt.Errorf("invalid ChunkMeta column/segment count")
			}
			left, err := cm.UnmarshalWithColumns(raw, nil)
			if err != nil || len(left) != 0 {
				return nil, fmt.Errorf("invalid ChunkMeta: remaining=%d error=%v", len(left), err)
			}
			if cm.sid == 0 || (len(f.chunks) > 0 && cm.sid <= f.chunks[len(f.chunks)-1].sid) {
				return nil, fmt.Errorf("invalid series ID order")
			}
			f.chunks = append(f.chunks, cm)
		}
		f.blocks = append(f.blocks, idx)
		metaStart += int64(idx.size)
	}
	if metaStart != metaEnd || int64(len(f.chunks)) != tr.idCount {
		return nil, fmt.Errorf("inconsistent ChunkMeta count/size")
	}
	if err := f.validateColumns(); err != nil {
		return nil, err
	}
	return f, nil
}

func (f *editableTSSP) validateColumns() error {
	ctx := NewReadContext(true)
	defer ctx.Release()
	pos := f.trailer.dataOffset
	end := pos + f.trailer.dataSize
	for i := range f.chunks {
		cm := &f.chunks[i]
		if cm.offset != pos || int64(cm.size) > end-pos || cm.segCount == 0 || cm.columnCount < 2 ||
			len(cm.colMeta) != int(cm.columnCount) || !cm.timeMeta().IsTime() || cm.timeMeta().ty != encoding.BlockInteger {
			return fmt.Errorf("chunk %d: unsupported TSSTORE layout", i)
		}
		for _, col := range cm.colMeta {
			switch col.ty {
			case encoding.BlockInteger, encoding.BlockFloat64, encoding.BlockBoolean, encoding.BlockString:
			default:
				return fmt.Errorf("chunk %d: unsupported column type %d", i, col.ty)
			}
			crcPos := pos
			if end-pos < crcSize || len(col.entries) != int(cm.segCount) {
				return fmt.Errorf("chunk %d: invalid column layout", i)
			}
			pos += crcSize
			for _, seg := range col.entries {
				if seg.offset != pos || seg.size == 0 || int64(seg.size) > end-pos {
					return fmt.Errorf("chunk %d column %s: noncontiguous/out-of-range segment (only attached TSSTORE supported)", i, col.name)
				}
				pos += int64(seg.size)
			}
			if crc32.ChecksumIEEE(f.data[crcPos+crcSize:pos]) != numberenc.UnmarshalUint32(f.data[crcPos:]) {
				return fmt.Errorf("chunk %d column %s: CRC32 mismatch", i, col.name)
			}
		}
		if pos != cm.offset+int64(cm.size) {
			return fmt.Errorf("chunk %d: data size mismatch", i)
		}
		var times [][]int64
		for j, seg := range cm.timeMeta().entries {
			var col record.ColVal
			if err := appendTimeColumnData(f.data[seg.offset:seg.offset+int64(seg.size)], &col, ctx, false); err != nil {
				return err
			}
			ts := slices.Clone(col.IntegerValues())
			if len(ts) == 0 || col.NilCount != 0 || slices.Min(ts) != cm.timeRange[j][0] || slices.Max(ts) != cm.timeRange[j][1] {
				return fmt.Errorf("chunk %d segment %d: invalid time range/values", i, j)
			}
			times = append(times, ts)
		}
		f.times = append(f.times, times)
	}
	if pos != end {
		return fmt.Errorf("unreferenced chunk data")
	}
	return nil
}

func (f *editableTSSP) rebuildTimePreAgg(chunk int) error {
	cm := &f.chunks[chunk]
	ctx := NewReadContext(true)
	defer ctx.Release()
	builders := ctx.preAggBuilders
	for i := range cm.colMeta {
		meta := &cm.colMeta[i]
		ref := record.Field{Name: meta.name, Type: int(meta.ty)}
		b := builders.aggBuilder(&ref)
		b.reset()
		for j, seg := range meta.entries {
			var col record.ColVal
			if !meta.IsTime() {
				if err := decodeColumnData(&ref, f.data[seg.offset:seg.offset+int64(seg.size)], &col, ctx, false); err != nil {
					return err
				}
				if col.Len != len(f.times[chunk][j]) {
					return fmt.Errorf("column %s row count differs from time", meta.name)
				}
			}
			b.addValues(&col, f.times[chunk][j])
		}
		meta.preAgg = b.marshal(nil)
	}
	return nil
}

func (f *editableTSSP) rewriteTime(chunk, segment int) ([]byte, error) {
	var col record.ColVal
	col.AppendIntegers(f.times[chunk][segment]...)
	coder := encoding.NewCoderContext()
	defer coder.Release()
	encoded, err := encoding.EncodeTimestampBlock(col.Val, EncodeColumnHeader(&col, nil, encoding.BlockInteger), coder)
	if err != nil {
		return nil, err
	}
	out := append([]byte(nil), f.data[:fileHeaderSize]...)
	for i := range f.chunks {
		cm := &f.chunks[i]
		cm.offset = int64(len(out))
		for j := range cm.colMeta {
			meta := &cm.colMeta[j]
			crcPos := len(out)
			out = numberenc.MarshalUint32Append(out, 0)
			for k := range meta.entries {
				seg := &meta.entries[k]
				payload := f.data[seg.offset : seg.offset+int64(seg.size)]
				if i == chunk && meta.IsTime() && k == segment {
					payload = encoded
				}
				if uint64(len(payload)) > math.MaxUint32 {
					return nil, fmt.Errorf("segment exceeds uint32 size")
				}
				seg.offset, seg.size = int64(len(out)), uint32(len(payload))
				out = append(out, payload...)
			}
			numberenc.MarshalUint32Copy(out[crcPos:], crc32.ChecksumIEEE(out[crcPos+crcSize:]))
		}
		if uint64(len(out))-uint64(cm.offset) > math.MaxUint32 {
			return nil, fmt.Errorf("chunk exceeds uint32 size")
		}
		cm.size = uint32(int64(len(out)) - cm.offset)
	}
	tr := f.trailer
	tr.dataSize = int64(len(out)) - tr.dataOffset
	metaStart := len(out)
	chunkPos := 0
	for i := range f.blocks {
		idx := &f.blocks[i]
		idx.offset = int64(len(out))
		var offsets []uint32
		for j := uint32(0); j < idx.count; j++ {
			if uint64(len(out))-uint64(idx.offset) > math.MaxUint32 {
				return nil, fmt.Errorf("ChunkMeta block exceeds uint32 size")
			}
			offsets = append(offsets, uint32(int64(len(out))-idx.offset))
			out = marshalEditedChunkMeta(&f.chunks[chunkPos], out)
			chunkPos++
		}
		out = numberenc.MarshalUint32SliceAppend(out, offsets)
		if uint64(len(out))-uint64(idx.offset) > math.MaxUint32 {
			return nil, fmt.Errorf("ChunkMeta block exceeds uint32 size")
		}
		idx.size = uint32(int64(len(out)) - idx.offset)
	}
	tr.indexSize = int64(len(out) - metaStart)
	for i := range f.blocks {
		out = f.blocks[i].marshal(out)
	}
	// Permutations preserve all ranges, row counts and IDs, so bloom and
	// IdTimePairs remain valid and can be copied without decoding/re-encoding.
	indexStart, indexSize := f.trailer.metaIndexOffsetSize()
	out = append(out, f.data[indexStart+indexSize:f.footer]...)
	tr.ChunkMetaCompressFlag = ChunkMetaCompressNone
	tr.ChunkMetaHeader = nil
	footer := int64(len(out))
	out = tr.Marshal(out)
	out = numberenc.MarshalInt64Append(out, footer)
	return out, nil
}

// Do not use ColumnMeta.marshal here: that method consults the process-global
// PreAggEnabled setting, whereas an offline edit must preserve file metadata.
func marshalEditedChunkMeta(cm *ChunkMeta, dst []byte) []byte {
	dst = numberenc.MarshalUint64Append(dst, cm.sid)
	dst = numberenc.MarshalInt64Append(dst, cm.offset)
	dst = numberenc.MarshalUint32Append(dst, cm.size)
	dst = numberenc.MarshalUint32Append(dst, cm.columnCount)
	dst = numberenc.MarshalUint32Append(dst, cm.segCount)
	for i := range cm.timeRange {
		dst = cm.timeRange[i].marshal(dst)
	}
	for _, col := range cm.colMeta {
		dst = numberenc.MarshalUint16Append(dst, uint16(len(col.name)))
		dst = append(dst, col.name...)
		dst = append(dst, col.ty)
		preAgg := col.preAgg
		if !col.IsTime() && bytes.Equal(preAgg, zeroPreAgg) {
			preAgg = nil
		}
		dst = numberenc.MarshalUint16Append(dst, uint16(len(preAgg)))
		dst = append(dst, preAgg...)
		for _, seg := range col.entries {
			dst = seg.marshal(dst)
		}
	}
	return dst
}

func publishTSSPEdit(name string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), ".tssp-time-edit-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// A hard link publishes the complete file atomically and fails if name
	// already exists, including aliases/symlinks to the source file.
	return os.Link(f.Name(), name)
}
