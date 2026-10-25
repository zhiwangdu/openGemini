# ts-tssp：TSSP 时间列二进制编辑工具

适用范围：当前源码的 **attached TSSTORE TSSP v2**，且 **ChunkMeta 不压缩**
（`[data] chunk-meta-compress-mode = 0`）。工具读取文件自身的标志；遇到 mode 1/2/3
直接报错。该前提仅关闭 ChunkMeta 压缩，time 数据本身仍使用时间编码。

用途是离线构造 `correctTimeDisorder` 的乱序输入。输入应是停止使用后的文件副本；
输出必须是不存在的新路径。工具不会连接数据库，也不会覆盖输入或现有输出。
当前实现将整个文件读入内存，适合本地复现文件；不支持 COLUMNSTORE、detached 文件、
跨 segment 重排、增删行或任意改变时间范围。

## 文件结构

```text
0                       16
| magic "53ac2021" (8) | version uint64 (8) |
| ChunkData ...                            |
| ChunkMeta block ...                      |
| MetaIndex item ...                       |
| BloomFilter | IdTimePairs                |
| Trailer                                 |
| trailerOffset int64 (8)                  | EOF
```

普通元数据无符号整数使用大端编码；下面标注的有符号 int64/i64 会先经
`numberenc.MarshalInt64Append` 做 ZigZag，再将结果作为 uint64 大端存储。
解码公式为 `(u >> 1) ^ -(u & 1)`。例如正数 footer 偏移 11410 在磁盘上的
uint64 值为 22820，不能直接用常规 big-endian signed int64 读取。
Trailer 中 ExtraData 的 flags 使用小端；单值列和各压缩编码也有自己的布局。

| 区域 | 内容及定位方式 |
| --- | --- |
| Header | ASCII magic 8 字节，version 8 字节，当前值 2 |
| ChunkData | 一个 SID 的所有列；每列为 `CRC32(4) + segment0 + segment1 + ...`，time 是最后一列 |
| ChunkMeta block | 若干 ChunkMeta 后跟 `uint32 offsets[count]`；offset 相对本 block 起点，不含末尾哨兵 |
| MetaIndex | 每项 40 字节：`id u64, minTime i64, maxTime i64, offset i64, count u32, size u32`；offset 是 ChunkMeta block 的文件绝对偏移 |
| BloomFilter | SID 布隆过滤器 |
| IdTimePairs | SID 对应的行数、时间等信息，供 sequencer 等使用 |
| Trailer | 各区段长度、SID/时间范围、MetaIndex 数量、bloom 参数、ExtraData、measurement 名称 |
| Footer | 最后 8 字节是 Trailer 的绝对偏移，读取从这里开始 |

Trailer 的前 48 字节依次是六个 int64：`dataOffset, dataSize, indexSize,
metaIndexSize, bloomSize, idTimeSize`。例如：

```text
ChunkMeta 起点 = dataOffset + dataSize
MetaIndex 起点 = dataOffset + dataSize + indexSize
IdTimePairs 起点 = MetaIndex 起点 + metaIndexSize + bloomSize
```

未压缩的每个 ChunkMeta 布局：

```text
sid u64 | chunkOffset i64 | chunkSize u32 | columnCount u32 | segmentCount u32
timeRange[segmentCount]: minTime i64 | maxTime i64
ColumnMeta[columnCount]:
    nameLength u16 | name bytes | type u8
    preAggLength u16 | preAgg bytes
    entries[segmentCount]: offset i64 | size u32
```

ColumnMeta.entries 的 offset 是文件绝对偏移，指向 segment header，**不包含列前的
4 字节 CRC**；size 包含 segment header 和编码数据。CRC32 IEEE 覆盖该列所有
segment 的连续字节。time 的 preAgg 记录行数；其他列的 min/max 预聚合可能带时间戳。

普通 time segment 为列 header 加时间编码 payload。无空值的新 header 通常为
`type/full 标记(1) + rows u32(4)`；旧 bitmap header 也可以解码。单行存在特殊编码。
时间编码见 `lib/encoding/timestamp.go`：const-delta、simple8b、Snappy、uncompressed。
交换相邻时间后可能从 const-delta 退回 Snappy/原始编码，长度会变化。

源码依据：`engine/immutable/{table.go,trailer.go,table_stat.go,tssp_file_meta.go,
chunkdata_builder_ts.go,column_builder.go,reader.go,msbuilder.go}`。

## 构建和使用

在仓库根目录执行，使用本机工具链和缓存依赖：

```sh
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go build -o /tmp/ts-tssp ./app/ts-tssp

# 查看 ChunkMeta 序号、SID、列名、segment 偏移/大小、行数和乱序位置
/tmp/ts-tssp inspect -in /tmp/source.tssp

# 加 -values 输出全部纳秒时间戳，便于保留修改前证据
/tmp/ts-tssp inspect -in /tmp/source.tssp -values > /tmp/before.json

# 第 1 个 ChunkMeta（从 0 开始），第 0 个 segment，交换第 1、2 行时间
/tmp/ts-tssp edit-time -in /tmp/source.tssp -out /tmp/disordered.tssp \
  -chunk 1 -segment 0 -swap 1,2 > /tmp/edit.json

# 或按 SID 选择 ChunkMeta；以下操作二选一
/tmp/ts-tssp edit-time -in /tmp/source.tssp -out /tmp/reversed.tssp \
  -sid 20 -segment 0 -reverse

# 指定完整时间排列（必须和原 segment 的时间戳多重集合相同）
# 此例仅适用于原 segment 恰有 100,200,300,400 四个时间戳的情况
/tmp/ts-tssp edit-time -in /tmp/source.tssp -out /tmp/permuted.tssp \
  -sid 20 -segment 0 -times 100,300,200,400

/tmp/ts-tssp inspect -in /tmp/disordered.tssp -values > /tmp/after.json
```

`-chunk` 是跨所有 MetaIndex block 的 ChunkMeta 序号；`-segment` 和 `-swap` 的行号
都从 0 开始，行号相对所选 segment。`-chunk` 与 `-sid` 必须且只能指定一个。
`first_disorder` 是首个满足 `times[i] < times[i-1]` 的 i；没有降序时为 -1，
它不表示重复时间检查通过。无变化的编辑会报错。

对正常严格递增 segment 使用 `-swap 1,2`，可保持首尾时间不动并产生明确的下降点。
只调整 time，其他列的行顺序不变，因此修改前后的时间与字段配对是有意改变的。
这能验证后续排序是否把整行一起移动。

编辑过程重编码所选 time segment，重算列 CRC，修正所有后继 segment、chunk 和
ChunkMeta block 偏移/大小，重写 MetaIndex、Trailer 和 footer。其他数据 segment
逐字节复制。目标 ChunkMeta 的各列 preAgg 依据新时间重新计算，防止 min/max
关联时间过期；时间多重集合不变，所以各级范围、bloom 和 IdTimePairs 可保留。
写出前重新解析并校验 CRC、布局、时间范围和所有 time segment；校验成功后才通过
临时文件发布输出，现有目标路径（含符号链接）会导致失败。

## 覆盖 correctTimeDisorder

触发链路：

```text
生成正常 TSSP → edit-time 构造下降点 → 生产 ChunkIterator 解码
→ NonStreamingCompaction（correct-time-disorder=true 时返回 true）
→ MmsTables.compact → record.SortRecordIfNeeded → ColumnSortHelper.Sort
→ WriteRecord → 新 TSSP
```

本地复现配置应包含：

```toml
[data]
  chunk-meta-compress-mode = 0

[data.compact]
  correct-time-disorder = true
```

开关为 true 会强制非流式 compaction，即使 `compaction-method=1`。
开关为 false 时，非流式路径调用 `record.CheckTimes`，下降点会产生
`the time column is not ordered` panic。已有 `TestCompactUnordered` 开启开关，
但没有通过二进制编辑注入 chunk 内乱序；本工具的集成测试补上这一输入。

```sh
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go test ./app/ts-tssp ./engine/immutable \
  -run 'TestTSSPTimeEditor|TestTSSPCLI|TestCompactUnordered' -count=1 -v
```

测试由正常 MsBuilder 生成 3 个 SID、多个 ChunkMeta block、每个 chunk 3 个 segment，
包含 int/float/bool/string 和空值；编辑 SID=20 的第二个 segment。验证：

- 非目标数据 segment、源文件、bloom/IdTimePairs 不变；新文件可由生产 reader 解码。
- 关闭修正时，在实际 `MmsTables.compact` 中触发乱序 panic。
- 开启修正时，同一文件经过实际 compaction，time 严格递增，各字段和空值正确随行移动。
- 三种压缩 ChunkMeta 被拒绝；越界、重复参数、非法排列、CRC 错误及覆盖输出被拒绝。

如需采集目标分支的覆盖率：

```sh
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go test ./engine/immutable \
  -run '^TestTSSPTimeEditorCorrectTimeDisorder$' -count=1 \
  -coverpkg=./engine/immutable,./lib/record -coverprofile=/tmp/tssp-time-cover.out
go tool cover -func=/tmp/tssp-time-cover.out
```

该测试覆盖 `compact.go` 中 `correctTimeDisorder` 的 true/false 两条分支，
`SortRecordIfNeeded` 的有序快速返回与实际排序路径均被执行。

要保留文件并手工运行 CLI，可选择一个新的输出目录：

```sh
TSSP_TIME_EDITOR_FIXTURE_DIR=/tmp/tssp-time-fixture \
  GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go test ./engine/immutable \
  -run '^TestTSSPTimeEditorExportFixture$' -count=1 -v
/tmp/ts-tssp inspect -in /tmp/tssp-time-fixture/00000001-0000-00000000.tssp -values
```

上述 go test 验证是**真实文件与 compaction 的集成测试**。
用于独立单机实例时，应在实例停止后替换隔离数据目录中的副本，保持原始 TSSP 文件名，
然后重启并触发 compaction。level-0 默认需要 8 个同组文件；仅放入一个编辑文件不会
自动满足 LevelCompact 的分组门槛。具体调度还受 measurement、level 和 compaction
开关影响。正常写入接口会排序，单靠逆序写入通常不能产生这种 chunk 内乱序样本。

## single 服务端到端验证

`scripts/repro_tssp_edit_single.py` 会启动真实的 `app/ts-server`（single 模式），
仅通过本机 `/write`、`/query` 和 `/debug/ctrl` 创建数据库、写入、刷盘和控制 compaction。
直接编辑 TSSP 的阶段会先停止该实例，保存原始文件，再替换本次隔离运行的数据文件。

```sh
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go build -mod=readonly \
  -o /tmp/ts-server ./app/ts-server
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go build -mod=readonly \
  -o /tmp/ts-tssp ./app/ts-tssp
python3 scripts/repro_tssp_edit_single.py \
  --binary /tmp/ts-server --tool /tmp/ts-tssp \
  --run-dir /tmp/tssp-edit-new-run \
  --port 18086 --keep-running
```

run-dir 必须是新路径；脚本不会复用或清空已有数据目录。监听端口全部绑定
`127.0.0.1`，包括 HTTP 18086、meta 18088/18091/18092、store 18400/18401。
不加 `--keep-running` 时，脚本在测试结束后停止自己启动的服务。

已完成以下真实 single 服务端到端验证：

| 阶段 | 结果 |
| --- | --- |
| HTTP 写入 2,500 行后 flush | 一个 SID、一个 TSSP，3 个 segment，行数 `[1000, 1000, 500]` |
| ChunkMeta 压缩 | mode=0 |
| 编辑第二个 segment | 交换 segment 行 1/2（整条记录行 1001/1002），`first_disorder=2` |
| time segment 编码大小 | 19 → 6068 字节，后继 segment 的 offset 随之调整 |
| TSSP 文件大小 | 11550 → 17599 字节 |
| 重启并补齐 7 个 L0 文件 | 正常调度将 8 个 L0 文件合并为 1 个 L1 文件 |
| 修正配置 | `correct-time-disorder=true`、`compaction-method=1`，由修正开关强制走非流式路径 |
| 合并后磁盘 time | 严格递增，segment 行数 `[1000, 1000, 507]` |
| HTTP 查询 | 全部 2507 行的时间、int/string/bool 配对正确；ASC 与 DESC 互为逆序 |
| 聚合 | count=2507，sum=3141271 |

运行目录保留 `single.conf`、`server.pid`、`bin/`、`data/`、`wal/`、`meta/`、`logs/`，
以及以下证据：

- `write-2500.lp`、`http-transcript.jsonl`：原始写入和管理/查询请求响应。
- `original/`、`edited/`：原始与编辑后 TSSP，文件名与实际服务生成的名称一致。
- `inspect-before.json`、`edit.json`、`inspect-after.json`、`inspect-compacted.json`：
  全部时间、segment 偏移、大小、乱序位置及修改报告。
- `query-before.json`、`query-after-{asc,desc,aggregate}.json`：公开查询接口的结果。
- `tool-commands.jsonl`、`server-{1,2}.stdout.log`、`result.json`：工具参数、服务日志和断言结论。
